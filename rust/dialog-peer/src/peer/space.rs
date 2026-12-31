//! Space capability providers for [`Peer`].

use core::fmt::Display;

use super::secret::seal_key;
use super::{Mode, Peer, PeerSpace};
use dialog_capability::access::{Access, FromCapability as _, Prove, Retain};
use dialog_capability::{Ability, Capability, Constraint, Effect, Policy, Provider, Subject};
use dialog_common::{ConditionalSend, ConditionalSync};
use dialog_credentials::key::{ExtractableKey, KeyExport};
use dialog_credentials::secret::{Context, SealedSecret};
use dialog_credentials::{
    Credential, Ed25519Signer, Ed25519Verifier, Extractable, Signer, SignerCredential,
};
use dialog_effects::space as space_fx;
use dialog_effects::storage::{self as storage_fx, LocationExt as _};
use dialog_repository::registry::RegistryEnv;
use dialog_repository::{secrets, spaces};
use dialog_storage::provider::storage::Storage;
use dialog_ucan::{Scope, Ucan, UcanDelegation};
use dialog_ucan_core::subject::Subject as UcanSubject;
use dialog_ucan_core::{DelegationBuilder, DelegationChain};
use dialog_varsig::{Did, Principal as _};

/// The context a space's key is sealed in, so a sealed key opens only as
/// one.
pub(crate) const SPACE_KEY: Context = Context::new("dialog.space/key");

/// A failure creating a space, as a storage error.
fn failed(error: impl Display) -> storage_fx::StorageError {
    storage_fx::StorageError::Storage(error.to_string())
}

/// The credential of a loaded space as a handle is given it: whole to one
/// that `holds_keys`, and without its signing key otherwise.
fn handed(credential: Credential, holds_keys: bool) -> Credential {
    match credential.signer() {
        Some(signer) if !holds_keys => Credential::from(signer.verifier()),
        _ => credential,
    }
}

#[dialog_capability::provider]
impl<S, M: Mode> Provider<space_fx::Load> for Peer<S, M>
where
    S: PeerSpace,
    Storage<S>: Provider<storage_fx::Load>,
    Self: RegistryEnv
        + Provider<Prove<Ucan>>
        + Provider<Retain<Ucan>>
        + ConditionalSend
        + ConditionalSync,
{
    /// A space name resolves to the repository the peer recorded under
    /// it, loaded from the peer's base directory when it is there, and
    /// from where it was recorded otherwise. A name the peer has no record
    /// of is looked for in its base directory, and recorded when found
    /// there.
    async fn execute(
        &self,
        input: Capability<space_fx::Load>,
    ) -> Result<Credential, storage_fx::StorageError> {
        let subject = input.subject();
        if *subject != *self.home() {
            return Err(storage_fx::StorageError::Storage(format!(
                "space load denied: subject {subject} does not match the home {}",
                self.home()
            )));
        }

        let name = &space_fx::Space::of(&input).name;
        if let Some((repository, location)) = self.recorded_space(name).await? {
            let credential = self.load_recorded(name, repository, location).await?;
            return Ok(handed(credential, self.holds_keys()));
        }

        // The home is the one space a peer is built over: it is mounted
        // when the peer opens, and every handle of the peer, its sessions
        // included, reaches it by its DID without proving anything more.
        if let Ok(repository) = name.parse::<Did>()
            && repository == *self.home()
            && let Some(credential) = self.storage.identity(&repository).await
        {
            return Ok(handed(credential, self.holds_keys()));
        }

        // Any other repository named by its DID is found by the
        // repository it is, from where this peer recorded it under
        // whatever name. A space another peer mounted in the same storage
        // is not reached this way: every load goes through where it is
        // recorded, and proves the storage's grant there.
        if let Ok(repository) = name.parse::<Did>()
            && let Some((name, location)) = self.located(&repository).await?
        {
            let credential = self.load_recorded(&name, repository, location).await?;
            return Ok(handed(credential, self.holds_keys()));
        }

        let location = storage_fx::Location::new(self.directory().clone(), name);
        let credential = self.load_at(location.clone()).await?;
        // Best-effort: the repository is where it is either way, and a
        // name left unrecorded is found here again the next time.
        let _ = self.record_space(&credential.did(), name, &location).await;
        Ok(handed(credential, self.holds_keys()))
    }
}

impl<S, M: Mode> Peer<S, M>
where
    S: PeerSpace,
    Storage<S>: Provider<storage_fx::Load>,
    Self: RegistryEnv + Provider<Prove<Ucan>>,
{
    /// The credential of the repository recorded as `name` at `location`.
    ///
    /// A location names a path, and the directory a peer keeps its spaces
    /// in can be moved, restored elsewhere or copied (#1810). So the base
    /// directory this peer was opened with is asked first, and what it
    /// holds under the name is taken when it is the repository recorded: a
    /// copy that asked the recorded place first would write into the
    /// original. A space recorded elsewhere on purpose is not in the base
    /// directory, and is loaded from where it was recorded.
    async fn load_recorded(
        &self,
        name: &str,
        repository: Did,
        location: storage_fx::Location,
    ) -> Result<Credential, storage_fx::StorageError> {
        let base = storage_fx::Location::new(self.directory().clone(), name);
        let mut passed = None;
        if base.uri() != location.uri() {
            match self.load_at(base.clone()).await {
                Ok(credential) if credential.did() == repository => {
                    // Best-effort: it is found here again without it.
                    let _ = self.record_space(&repository, name, &base).await;
                    return Ok(credential);
                }
                Ok(other) => passed = Some(format!("{} holds {}", base.uri(), other.did())),
                Err(storage_fx::StorageError::NotFound(_)) => {
                    let occupied = S::occupied(&base)
                        .await
                        .map_err(|error| storage_fx::StorageError::Storage(error.to_string()))?;
                    // What is left of a space, or a copy of one without its
                    // key file: whose it was is not known, so it may be the
                    // recorded one, and the original is not to be written in
                    // its stead.
                    if occupied {
                        return Err(storage_fx::StorageError::Missing {
                            name: name.into(),
                            repository,
                            reason: format!(
                                "{} holds no identity. It is recorded at {}, which was not \
                                 asked: move away what is at the first to open it from there",
                                base.uri(),
                                location.uri()
                            ),
                        });
                    }
                }
                // Something is there, and it may be a copy of the recorded
                // one: the original is not to be written in its stead.
                Err(error) => return Err(error),
            }
        }
        let held = match self.load_at(location.clone()).await {
            Ok(credential) if credential.did() == repository => return Ok(credential),
            Ok(other) => other.did().to_string(),
            Err(storage_fx::StorageError::NotFound(_)) => "nothing".into(),
            Err(error) => return Err(error),
        };
        let mut reason = format!("{} holds {held}", location.uri());
        if let Some(passed) = passed {
            reason = format!("{reason}, and {passed}");
        }
        Err(storage_fx::StorageError::Missing {
            name: name.into(),
            repository,
            reason,
        })
    }
}

impl<S, M: Mode> Peer<S, M>
where
    S: Clone + ConditionalSend + ConditionalSync + 'static,
    Self: RegistryEnv,
{
    /// The repository this peer recorded under `name`, and where it is
    /// stored, if it recorded one.
    async fn recorded_space(
        &self,
        name: &str,
    ) -> Result<Option<(Did, storage_fx::Location)>, storage_fx::StorageError> {
        let state = self.state();
        let failed = |error: String| storage_fx::StorageError::Storage(error);
        state
            .refresh(self)
            .await
            .map_err(|error| failed(error.to_string()))?;
        let mut found = spaces::find(state, &self.holder(), name, self)
            .await
            .map_err(|error| failed(error.to_string()))?;
        match found.len() {
            0 => Ok(None),
            1 => Ok(found.pop()),
            _ => Err(failed(format!(
                "more than one repository is recorded as {name}"
            ))),
        }
    }

    /// A name this peer recorded the repository `repository` under, and
    /// where it is stored.
    async fn located(
        &self,
        repository: &Did,
    ) -> Result<Option<(String, storage_fx::Location)>, storage_fx::StorageError> {
        let found = spaces::locate(self.state(), &self.holder(), repository, self)
            .await
            .map_err(|error| storage_fx::StorageError::Storage(error.to_string()))?;
        Ok(found.into_iter().next())
    }

    /// Record that the repository `repository` is known as `name` and
    /// stored at `location`.
    ///
    /// Best-effort: the repository is where it is either way, and a name
    /// left unrecorded is found in the base directory and recorded the
    /// next time it is loaded.
    async fn record_space(
        &self,
        repository: &Did,
        name: &str,
        location: &storage_fx::Location,
    ) -> Result<(), storage_fx::StorageError> {
        spaces::record(
            self.state(),
            &self.holder(),
            repository,
            name,
            location,
            self,
        )
        .await
        .map_err(failed)
    }

    /// Keep a copy of the key of the repository `repository` for the peer
    /// this handle acts for, so it signs as a space it created or adopted
    /// without the persona's key.
    async fn keep_copy(
        &self,
        repository: &Did,
        seed: &[u8],
    ) -> Result<(), storage_fx::StorageError> {
        let holder = self.holder();
        let sealed = seal_key(seed, &holder).await.map_err(failed)?;
        secrets::grant(self.state(), repository, &holder, sealed, self)
            .await
            .map_err(failed)
    }

    /// Keep the key of the repository `repository`, sealed to `persona`,
    /// in this peer's state: a principal whose key is held sealed.
    async fn seal_space(
        &self,
        repository: &Did,
        persona: &Did,
        sealed: Vec<u8>,
    ) -> Result<(), storage_fx::StorageError> {
        spaces::seal(self.state(), repository, persona, sealed, self)
            .await
            .map_err(failed)
    }
}

impl<S: Clone, M: Mode> Peer<S, M>
where
    Storage<S>: Provider<storage_fx::Load>,
{
    /// The credential of the space stored at `location`.
    async fn load_at(
        &self,
        location: storage_fx::Location,
    ) -> Result<Credential, storage_fx::StorageError>
    where
        Self: Provider<Prove<Ucan>>,
    {
        let load = Subject::from(self.system().clone())
            .attenuate(storage_fx::Storage)
            .attenuate(location)
            .load();
        self.may_mount(&load).await?;
        load.perform(&self.storage).await
    }
}

impl<S> Peer<S, super::Local>
where
    S: Clone + ConditionalSend + ConditionalSync + 'static,
    Storage<S>: Provider<storage_fx::Load>,
    Self: RegistryEnv
        + Provider<Prove<Ucan>>
        + Provider<Retain<Ucan>>
        + ConditionalSend
        + ConditionalSync,
{
    /// Take custody of a space whose key the application holds: seal the
    /// key to the persona this peer acts for, record the space as a
    /// principal held sealed, and have it delegate to the persona, as
    /// creating it would have.
    ///
    /// The one way a space's key enters a peer from outside: a space made
    /// before keys were sealed, whose key the application recovered from
    /// its own custody, or one another application created. Nothing is
    /// read from the storage: a signing key a space still holds there is
    /// never handed to anyone, and the application brings the key.
    pub async fn adopt_space(
        &self,
        key: Ed25519Signer<Extractable>,
    ) -> Result<(), storage_fx::StorageError> {
        // Other algorithms are features; without them this always holds.
        #[allow(irrefutable_let_patterns)]
        let KeyExport::Extractable(seed) = key.export().await.map_err(failed)? else {
            return Err(failed("the space's key is not extractable"));
        };
        let signer = Signer::from(
            Ed25519Signer::import(KeyExport::Extractable(seed.clone()))
                .await
                .map_err(failed)?,
        );
        if signer.did() == *self.home() {
            return Err(failed("the home is this peer's own identity, not a space"));
        }
        let persona = self.authority().await.map_err(failed)?;
        let sealed = self.seal_to_persona(&persona, &seed).await?;
        self.delegate_to_persona(&persona, &signer).await?;
        self.seal_space(&signer.did(), &persona, sealed.to_bytes())
            .await?;
        self.keep_copy(&signer.did(), &seed).await
    }
}

impl<S: Clone, M: Mode> Peer<S, M> {
    /// The peer this handle acts for, whose records of spaces it reads:
    /// itself when it holds its key, and the peer it was built from when
    /// it is a session (see [`Inner::holder`](super::Inner)).
    pub(crate) fn holder(&self) -> Did {
        self.inner.holder.clone()
    }

    /// `seed`, sealed to `persona`.
    async fn seal_to_persona(
        &self,
        persona: &Did,
        seed: &[u8],
    ) -> Result<SealedSecret, storage_fx::StorageError> {
        let persona: Ed25519Verifier = persona.to_string().parse().map_err(|_| {
            failed(format!(
                "the persona {persona} has no key to seal the space's key to"
            ))
        })?;
        persona
            .secret(SPACE_KEY)
            .conceal(seed)
            .await
            .map_err(failed)
    }

    /// Have the space `space` is the key of delegate its whole authority
    /// to `persona`, and retain the delegation where the peer proves from.
    async fn delegate_to_persona(
        &self,
        persona: &Did,
        space: &Signer,
    ) -> Result<UcanDelegation, storage_fx::StorageError>
    where
        Self: Provider<Retain<Ucan>>,
    {
        let delegation = DelegationBuilder::new()
            .issuer(space.clone())
            .audience(persona)
            .subject(UcanSubject::Specific(space.did()))
            .command(Vec::new())
            .try_build()
            .await
            .map_err(|error| storage_fx::StorageError::Storage(format!("{error:?}")))?;
        let delegation = UcanDelegation::new(DelegationChain::new(delegation));
        Subject::from(self.home().clone())
            .attenuate(Access)
            .invoke(Retain::<Ucan>::new(delegation.clone()))
            .perform(self)
            .await
            .map_err(|error| {
                storage_fx::StorageError::Storage(format!(
                    "the space's delegation to its persona was not kept: {error}"
                ))
            })?;
        Ok(delegation)
    }

    /// Refuse `mount` unless this peer can prove the storage's system
    /// granted it: directly, for the peer acting as itself, or through
    /// the peer it is a session of.
    pub(crate) async fn may_mount<Fx>(
        &self,
        mount: &Capability<Fx>,
    ) -> Result<(), storage_fx::StorageError>
    where
        Self: Provider<Prove<Ucan>>,
        Fx: Effect + Clone,
        Fx::Of: Constraint,
        Capability<Fx>: Ability,
    {
        Subject::from(self.did())
            .attenuate(Access)
            .invoke(Prove::<Ucan>::new(
                self.did(),
                Scope::from_capability(mount),
            ))
            .perform(self)
            .await
            .map(|_| ())
            .map_err(|error| {
                storage_fx::StorageError::Storage(format!(
                    "mounting a space is not authorized: {error}"
                ))
            })
    }
}

#[dialog_capability::provider]
impl<S, M: Mode> Provider<space_fx::Create> for Peer<S, M>
where
    S: PeerSpace,
    Storage<S>: Provider<storage_fx::Create> + Provider<storage_fx::Load>,
    Self: RegistryEnv
        + Provider<Prove<Ucan>>
        + Provider<Retain<Ucan>>
        + ConditionalSend
        + ConditionalSync,
{
    async fn execute(
        &self,
        input: Capability<space_fx::Create>,
    ) -> Result<Credential, storage_fx::StorageError> {
        let subject = input.subject();
        if *subject != *self.home() {
            return Err(storage_fx::StorageError::Storage(format!(
                "space create denied: subject {subject} does not match the home {}",
                self.home()
            )));
        }

        let name = &space_fx::Space::of(&input).name;
        let key = match &space_fx::Create::of(&input).key {
            Some(key) => key.0.clone(),
            None => <Ed25519Signer<Extractable> as ExtractableKey>::generate()
                .await
                .map_err(failed)?,
        };

        // The space's key is sealed to the persona it delegates to, and
        // kept only as that: the persona can reach it, to name co-owners
        // or rotate, and nothing else can.
        // Only the browser has a second, opaque kind of export; natively
        // every export is the seed.
        #[allow(irrefutable_let_patterns)]
        let KeyExport::Extractable(seed) = key.export().await.map_err(failed)? else {
            return Err(failed("the space's key is not extractable"));
        };
        let persona = self.authority().await.map_err(failed)?;
        let sealed = self.seal_to_persona(&persona, &seed).await?;
        let signer = Signer::from(
            Ed25519Signer::import(KeyExport::Extractable(seed.clone()))
                .await
                .map_err(failed)?,
        );
        let location = storage_fx::Location::new(self.directory().clone(), name);
        let create = Subject::from(self.system().clone())
            .attenuate(storage_fx::Storage)
            .attenuate(location.clone())
            .create(Credential::from(signer.verifier()));
        self.may_mount(&create).await?;

        // The key is in custody and the space delegates to its persona
        // before the space exists: a create that stops after the space is
        // made would otherwise leave a name nobody can ever sign as. A
        // create that stops before it leaves records naming a space that
        // was never made, which the next attempt, with a key of its own,
        // does not see. When the storage refuses, the records go.
        self.seal_space(&signer.did(), &persona, sealed.to_bytes())
            .await?;
        let delegation = self.delegate_to_persona(&persona, &signer).await?;

        // The space keeps its identity, not its key: whoever holds the
        // storage finds nothing to sign as the space with.
        let created = match create.perform(&self.storage).await {
            Ok(created) => created,
            Err(error) => {
                let _ = self.retract(delegation).await;
                let _ = secrets::forget_principal(self.state(), &signer.did(), self).await;
                return Err(error);
            }
        };
        self.keep_copy(&created.did(), &seed).await?;
        self.record_space(&created.did(), name, &location).await?;
        Ok(Credential::Signer(SignerCredential::from(signer)))
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod moved_tests;

#[cfg(test)]
mod tests {
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use crate::helpers::{
        onboard, test_credential_store, test_custodian, test_grant, test_storage, test_system,
        unique_name,
    };
    use crate::{ClaimExt as _, Peer, SpaceVaultExt as _};
    use dialog_capability::access::{Access, Prove};
    use dialog_capability::{Subject, did};
    use dialog_credentials::key::{ExtractableKey, KeyExport};
    use dialog_credentials::secret::{Context, SealedSecret};
    use dialog_credentials::{Credential, Ed25519Signer, Extractable, Signer, SignerCredential};
    use dialog_effects::credential::CredentialError;
    use dialog_effects::storage::{self as storage_fx, Directory, Location, LocationExt as _};
    use dialog_identity::OpenCredential;
    use dialog_repository::secrets::{self, PERSONA};
    use dialog_repository::{
        BranchReference, LoadRepositoryError, Repository, RepositoryExt as _, spaces,
    };
    use dialog_storage::provider::storage::{CredentialStore, Storage, VolatileSpace};
    use dialog_ucan::{Parameters, Scope, Ucan, UcanDelegation};
    use dialog_ucan_core::command::Command as UcanCommand;
    use dialog_ucan_core::subject::Subject as UcanSubject;
    use dialog_ucan_core::{DelegationBuilder, DelegationChain};
    use dialog_varsig::Principal as _;

    /// Where a test peer acting as `credential` keeps its home space.
    fn home_of(credential: &SignerCredential) -> Location {
        Location::new(
            Directory::Temp,
            format!("home.{}", credential.did().to_string().replace(':', "-")),
        )
    }

    /// A peer over `storage` acting as `credential`, looking for names it
    /// has no record of under `base`.
    async fn peer_at(
        storage: &Storage<VolatileSpace>,
        credential: &SignerCredential,
        base: &str,
    ) -> anyhow::Result<Peer<VolatileSpace>> {
        let peer = Peer::new(credential.clone())
            .at(home_of(credential))
            .with(storage.clone())
            .space(Repository::from(credential.did()).branch("main"))
            .grant(test_grant().await)
            .base(Directory::At(base.into()))
            .await?;
        onboard(&peer).await?;
        Ok(peer)
    }

    /// A name resolves to the repository recorded under it, loaded from
    /// where it was recorded, though the peer now looks for names it has
    /// no record of somewhere else.
    #[dialog_common::test]
    async fn it_resolves_a_name_from_where_it_was_recorded() -> anyhow::Result<()> {
        let storage = test_storage().await;
        let credential = OpenCredential::open(unique_name("alice"))
            .perform(&test_credential_store())
            .await?;
        let name = unique_name("notes");

        let first = peer_at(&storage, &credential, "/first").await?;
        let created = first.space(name.clone()).create().perform(&first).await?;

        let second = peer_at(&storage, &credential, "/second").await?;
        let loaded = second.space(name).load().perform(&second).await?;
        assert_eq!(loaded.did(), created.did());
        Ok(())
    }

    /// A name that only looks like a DID (a valid one with a stray ", "
    /// after it, as two joined copies of a header read) names no
    /// repository: loading it is an error, not an abort.
    #[dialog_common::test]
    async fn it_refuses_a_name_that_only_looks_like_a_did() -> anyhow::Result<()> {
        let storage = test_storage().await;
        let credential = OpenCredential::open(unique_name("alice"))
            .perform(&test_credential_store())
            .await?;
        let peer = peer_at(&storage, &credential, "/lookalike").await?;
        let name = format!("{}, ", credential.did());
        let loaded = peer.space(name.clone()).load().perform(&peer).await;
        assert!(
            matches!(
                loaded,
                Err(dialog_repository::LoadRepositoryError::Storage(
                    storage_fx::StorageError::NotFound(_)
                ))
            ),
            "a name that is not a DID is looked for as a name, and not found"
        );
        assert!(
            peer.recorded_space(&name).await?.is_none(),
            "a name that was not found is not recorded"
        );
        Ok(())
    }

    /// Only the system a storage belongs to grants mounting spaces in
    /// it: a peer built over a storage it was granted nothing over is
    /// refused rather than granted it.
    #[dialog_common::test]
    async fn it_refuses_to_build_a_peer_over_a_storage_it_was_not_granted() -> anyhow::Result<()> {
        let system = SignerCredential::from(Ed25519Signer::generate().await?);
        let storage = Storage::volatile().owned_by(system.did());
        let credential = OpenCredential::open(unique_name("alice"))
            .perform(&test_credential_store())
            .await?;
        let built = Peer::new(credential.clone())
            .at(home_of(&credential))
            .with(storage)
            .space(Repository::from(credential.did()).branch("main"))
            .await;
        assert!(
            built.is_err(),
            "a peer was built over a storage nobody granted it"
        );
        Ok(())
    }

    /// Opening a space mounts it in storage, which is the storage's to
    /// allow: a session its peer granted nothing over storage is refused,
    /// while one granted everything the peer holds opens it.
    #[dialog_common::test]
    async fn it_opens_a_space_for_a_session_only_with_the_storages_authority() -> anyhow::Result<()>
    {
        let storage = test_storage().await;
        let credential = OpenCredential::open(unique_name("alice"))
            .perform(&test_credential_store())
            .await?;
        let peer = peer_at(&storage, &credential, "/gate").await?;
        let name = unique_name("notes");
        peer.space(name.clone()).create().perform(&peer).await?;

        let elsewhere = Ed25519Signer::generate().await?;
        let scoped = peer
            .session(b"scoped")
            .space(peer.state())
            .allow(Subject::from(elsewhere.did()).claim(peer.credential()))
            .await?;
        let refused = peer.space(name.clone()).load().perform(&scoped).await;
        assert!(
            refused.is_err(),
            "a session with no storage authority mounted a space"
        );
        // Nor does it get further through a handle that does not say it is
        // a session, and nothing it asked for is left mounted.
        let acting = peer
            .space(name.clone())
            .load()
            .perform(&scoped.acting())
            .await;
        assert!(
            matches!(acting, Err(LoadRepositoryError::Storage(_))),
            "{:?}",
            acting.err()
        );

        let trusted = peer
            .session(b"trusted")
            .space(peer.state())
            .allow(Subject::any().claim(peer.credential()))
            .await?;
        let loaded = peer.space(name).load().perform(&trusted).await?;
        assert!(!loaded.did().to_string().is_empty());
        Ok(())
    }

    /// A space keeps no signing key: whoever holds the storage finds the
    /// space's identity there, but nothing to sign as it with.
    #[dialog_common::test]
    async fn it_keeps_no_signing_key_in_a_created_space() -> anyhow::Result<()> {
        let storage = test_storage().await;
        let credential = OpenCredential::open(unique_name("alice"))
            .perform(&test_credential_store())
            .await?;
        let peer = peer_at(&storage, &credential, "/keys").await?;
        let created = peer
            .space(unique_name("notes"))
            .create()
            .perform(&peer)
            .await?;

        let stored = storage
            .identity(&created.did())
            .await
            .expect("the space is mounted");
        assert!(
            matches!(stored, Credential::Verifier(_)),
            "the space holds its signing key"
        );
        Ok(())
    }

    /// A space delegates to the persona it is created for, so the peer
    /// acting for that persona proves its authority over the space with
    /// no delegation minted by hand.
    #[dialog_common::test]
    async fn it_proves_authority_over_a_space_it_created() -> anyhow::Result<()> {
        let storage = test_storage().await;
        let credential = OpenCredential::open(unique_name("alice"))
            .perform(&test_credential_store())
            .await?;
        let peer = peer_at(&storage, &credential, "/authority").await?;
        let created = peer
            .space(unique_name("notes"))
            .create()
            .perform(&peer)
            .await?;

        let scope = Scope {
            subject: UcanSubject::Specific(created.did()),
            command: UcanCommand(vec!["archive".to_string()]),
            parameters: Parameters::default(),
        };
        Subject::from(peer.did())
            .attenuate(Access)
            .invoke(Prove::<Ucan>::new(peer.did(), scope))
            .perform(&peer)
            .await?;
        Ok(())
    }

    /// A peer refused its storage mounts nothing in it: the home it would
    /// have been built over is not left mounted for others to find.
    #[dialog_common::test]
    async fn it_mounts_nothing_for_a_peer_it_refuses() -> anyhow::Result<()> {
        let system = SignerCredential::from(Ed25519Signer::generate().await?);
        let storage = Storage::volatile().owned_by(system.did());
        let credential = OpenCredential::open(unique_name("alice"))
            .perform(&test_credential_store())
            .await?;
        let refused = Peer::new(credential.clone())
            .at(home_of(&credential))
            .with(storage.clone())
            .space(Repository::from(credential.did()).branch("main"))
            .await;
        assert!(refused.is_err(), "a peer with no grant was built");
        assert!(
            storage.identity(&credential.did()).await.is_none(),
            "the refused peer left its home mounted"
        );
        Ok(())
    }

    /// A create the storage refuses leaves nothing behind: no key in
    /// custody for a space that was never made, and no delegation from it.
    #[dialog_common::test]
    async fn it_leaves_nothing_behind_when_the_storage_refuses_a_space() -> anyhow::Result<()> {
        use dialog_capability::access::Export;

        let storage = test_storage().await;
        let credential = OpenCredential::open(unique_name("alice"))
            .perform(&test_credential_store())
            .await?;
        let peer = peer_at(&storage, &credential, "/refused").await?;
        let name = unique_name("notes");
        peer.space(name.clone()).create().perform(&peer).await?;
        let persona = peer.authority().await?;
        let held = secrets::held_by(peer.state(), &persona, &peer).await?.len();
        let retained = Subject::from(peer.did())
            .attenuate(Access)
            .invoke(Export::<Ucan>::new())
            .perform(&peer)
            .await?
            .len();

        let refused = peer.space(name).create().perform(&peer).await;
        assert!(refused.is_err(), "a name in use was created again");
        assert_eq!(
            secrets::held_by(peer.state(), &persona, &peer).await?.len(),
            held,
            "a key stayed in custody for a space that was never made"
        );
        assert_eq!(
            Subject::from(peer.did())
                .attenuate(Access)
                .invoke(Export::<Ucan>::new())
                .perform(&peer)
                .await?
                .len(),
            retained,
            "a delegation stayed from a space that was never made"
        );
        Ok(())
    }

    /// A space's key is kept the way tonk keeps custody: a principal whose
    /// seed is held sealed, pointing at the message sealed to the persona.
    #[dialog_common::test]
    async fn it_keeps_a_space_key_as_a_principal_held_sealed() -> anyhow::Result<()> {
        let storage = test_storage().await;
        let credential = OpenCredential::open(unique_name("alice"))
            .perform(&test_credential_store())
            .await?;
        let peer = peer_at(&storage, &credential, "/principal").await?;
        let created = peer
            .space(unique_name("notes"))
            .create()
            .perform(&peer)
            .await?;

        let held = secrets::held_principal(peer.state(), &created.did(), &peer)
            .await?
            .expect("the space is recorded as a principal held sealed");
        assert_eq!(held.kind, "space");
        assert_eq!(held.to, peer.authority().await?);
        Ok(())
    }

    /// An invite principal held for the persona follows a handover with
    /// the chain it holds its authority by: the persona's authority over
    /// the space it was invited to runs space → invite → persona, and after
    /// the handover space → invite → owner, never a lone invite → owner
    /// link that proves nothing.
    #[dialog_common::test]
    async fn it_hands_an_invite_over_with_the_chain_it_holds() -> anyhow::Result<()> {
        let storage = test_storage().await;
        let credential = OpenCredential::open(unique_name("alice"))
            .perform(&test_credential_store())
            .await?;
        let peer = peer_at(&storage, &credential, "/invite-handover").await?;

        // Someone else's space invited a principal whose key this peer holds.
        let space = Ed25519Signer::generate().await?;
        let invite = <Ed25519Signer<Extractable> as ExtractableKey>::generate().await?;
        let invited = DelegationBuilder::new()
            .issuer(Signer::from(space.clone()))
            .audience(&invite.did())
            .subject(UcanSubject::Specific(space.did()))
            .command(vec!["archive".to_string()])
            .try_build()
            .await
            .map_err(|error| anyhow::anyhow!("{error:?}"))?;
        peer.access()
            .save(UcanDelegation::new(DelegationChain::new(invited)))
            .perform(&peer)
            .await?;
        peer.adopt_principal("invite", invite.clone()).await?;
        let persona = peer.authority().await?;
        let before = proven_through(&peer, &persona, &space.did()).await?;
        assert_eq!(before, vec![space.did(), invite.did()]);

        let custodian = test_custodian(&peer).await?;
        let vault = peer
            .state()
            .vault(PERSONA)
            .load()
            .via(&custodian)
            .perform(&peer)
            .await?;
        let owner = Ed25519Signer::generate().await?;
        let powerline = DelegationBuilder::new()
            .issuer(Signer::from(owner.clone()))
            .audience(&peer.did())
            .subject(UcanSubject::Any)
            .command(Vec::new())
            .try_build()
            .await
            .map_err(|error| anyhow::anyhow!("{error:?}"))?;
        peer.access()
            .save(UcanDelegation::new(DelegationChain::new(powerline)))
            .perform(&peer)
            .await?;
        vault.hand_over(owner.did()).perform(&peer).await?;

        let after = proven_through(&peer, &owner.did(), &space.did()).await?;
        assert_eq!(after, vec![space.did(), invite.did()]);
        for delegation in peer.issued_by(&invite.did()).await? {
            assert_ne!(
                delegation.chain().audience(),
                &persona,
                "the invite's delegation to the old persona is retracted"
            );
        }
        Ok(())
    }

    /// The issuers of the chain proving `principal` may archive `space`,
    /// root first, checked to end at `principal`.
    async fn proven_through(
        peer: &Peer<VolatileSpace>,
        principal: &dialog_varsig::Did,
        space: &dialog_varsig::Did,
    ) -> anyhow::Result<Vec<dialog_varsig::Did>> {
        let scope = Scope {
            subject: UcanSubject::Specific(space.clone()),
            command: UcanCommand(vec!["archive".to_string()]),
            parameters: Parameters::default(),
        };
        let proof = Subject::from(peer.did())
            .attenuate(Access)
            .invoke(Prove::<Ucan>::new(principal.clone(), scope))
            .perform(peer)
            .await?;
        let last = proof.proofs.last().expect("a chain proves it");
        assert_eq!(
            last.0.audience(),
            principal,
            "the chain ends at the principal"
        );
        Ok(proof
            .proofs
            .iter()
            .map(|certificate| certificate.0.issuer().clone())
            .collect())
    }

    /// A persona handed over to a key its owner holds keeps its spaces,
    /// and needs only the owner's DID: the peer acts for the owner, the
    /// owner's key opens the persona and the old custodian no longer
    /// does, and the peer proves authority over the space through the
    /// owner.
    #[dialog_common::test]
    async fn it_hands_a_persona_over_to_a_key_its_owner_holds() -> anyhow::Result<()> {
        let storage = test_storage().await;
        let credential = OpenCredential::open(unique_name("alice"))
            .perform(&test_credential_store())
            .await?;
        let peer = peer_at(&storage, &credential, "/handover").await?;
        let created = peer
            .space(unique_name("notes"))
            .create()
            .perform(&peer)
            .await?;
        let custodian = test_custodian(&peer).await?;
        let persona = peer
            .state()
            .vault(PERSONA)
            .load()
            .via(&custodian)
            .perform(&peer)
            .await?;

        // What sign-in brings: the owner's delegation to the peer, and
        // the owner's DID, never its key.
        let owner = <Ed25519Signer<Extractable> as ExtractableKey>::generate().await?;
        let powerline = DelegationBuilder::new()
            .issuer(Signer::from(
                Ed25519Signer::import(&seed_of(&owner).await?).await?,
            ))
            .audience(&peer.did())
            .subject(UcanSubject::Any)
            .command(Vec::new())
            .try_build()
            .await
            .map_err(|error| anyhow::anyhow!("{error:?}"))?;
        peer.access()
            .save(UcanDelegation::new(DelegationChain::new(powerline)))
            .perform(&peer)
            .await?;
        persona.hand_over(owner.did()).perform(&peer).await?;
        assert_eq!(peer.authority().await?, owner.did());

        let refused = peer
            .state()
            .vault(PERSONA)
            .load()
            .via(&custodian)
            .perform(&peer)
            .await;
        assert!(
            matches!(refused, Err(CredentialError::Withheld(_))),
            "{refused:?}"
        );
        let owner = SignerCredential::from(Ed25519Signer::import(&seed_of(&owner).await?).await?);
        let opened = peer
            .state()
            .vault(PERSONA)
            .load()
            .via(&owner)
            .perform(&peer)
            .await?;
        assert_eq!(*opened.did(), owner.did());
        let sealed = opened.add(peer.did()).perform(&peer).await;
        assert!(
            matches!(sealed, Err(CredentialError::Withheld(_))),
            "the owner's key is sealed to no one else: {sealed:?}"
        );
        let held = secrets::held_principal(peer.state(), &created.did(), &peer)
            .await?
            .expect("the space's key is held");
        assert_eq!(held.kind, spaces::SPACE);
        assert_eq!(held.to, owner.did());

        let scope = Scope {
            subject: UcanSubject::Specific(created.did()),
            command: UcanCommand(vec!["archive".to_string()]),
            parameters: Parameters::default(),
        };
        Subject::from(peer.did())
            .attenuate(Access)
            .invoke(Prove::<Ucan>::new(peer.did(), scope))
            .perform(&peer)
            .await?;
        Ok(())
    }

    /// The seed of an extractable key.
    async fn seed_of(key: &Ed25519Signer<Extractable>) -> anyhow::Result<[u8; 32]> {
        #[allow(irrefutable_let_patterns)]
        let KeyExport::Extractable(seed) = key.export().await? else {
            anyhow::bail!("not extractable");
        };
        Ok(seed.as_slice().try_into()?)
    }

    /// A session finds a space by the name its peer recorded it under,
    /// whichever repository the peer's key names: the record is the
    /// peer's, not the home's, and a session of the peer reads the
    /// peer's.
    #[dialog_common::test]
    async fn it_resolves_a_sessions_names_through_its_peer() -> anyhow::Result<()> {
        let storage = test_storage().await;
        let credential = OpenCredential::open(unique_name("alice"))
            .perform(&test_credential_store())
            .await?;
        let alice = peer_at(&storage, &credential, "/shared").await?;
        let bob = OpenCredential::open(unique_name("bob"))
            .perform(&test_credential_store())
            .await?;
        let bob = Peer::new(bob)
            .space(BranchReference::from(alice.state()))
            .with(storage.clone())
            .grant(test_grant().await)
            .await?;
        assert_ne!(bob.did(), *bob.home(), "bob's key names alice's home");
        let name = unique_name("notes");
        let created = bob.space(name.clone()).create().perform(&bob).await?;

        let session = bob
            .session(b"worker")
            .space(bob.state())
            .allow(Subject::any())
            .await?;
        let loaded = session.space(name.clone()).load().perform(&session).await?;
        assert_eq!(loaded.did(), created.did());
        assert!(
            alice.space(name).load().perform(&alice).await.is_err(),
            "alice knows no space by bob's name"
        );
        Ok(())
    }

    /// The peer that creates a space keeps its own copy of the space's
    /// key, the key is held sealed to the persona, and the space delegates
    /// to the persona. Another peer of the same persona keeps no copy.
    #[dialog_common::test]
    async fn it_keeps_a_copy_of_a_created_spaces_key_for_its_peer() -> anyhow::Result<()> {
        let storage = test_storage().await;
        let credential = OpenCredential::open(unique_name("alice"))
            .perform(&test_credential_store())
            .await?;
        let peer = peer_at(&storage, &credential, "/copy").await?;
        let created = peer
            .space(unique_name("notes"))
            .create()
            .perform(&peer)
            .await?;
        assert!(
            !secrets::keys_of(peer.state(), &created.did(), &peer.did(), &peer)
                .await?
                .is_empty(),
            "the creator keeps a copy"
        );
        let persona = peer.authority().await?;
        let held = secrets::held_principal(peer.state(), &created.did(), &peer)
            .await?
            .expect("the space's key is held");
        assert_eq!(held.kind, spaces::SPACE);
        assert_eq!(held.to, persona);
        let audiences: Vec<_> = peer
            .issued_by(&created.did())
            .await?
            .into_iter()
            .map(|delegation| delegation.chain().audience().clone())
            .collect();
        assert!(audiences.contains(&persona), "{audiences:?}");

        let other = OpenCredential::open(unique_name("bob"))
            .perform(&test_credential_store())
            .await?;
        let other = Peer::new(other)
            .space(BranchReference::from(peer.state()))
            .with(storage.clone())
            .grant(test_grant().await)
            .await?;
        assert!(
            secrets::keys_of(other.state(), &created.did(), &other.did(), &other)
                .await?
                .is_empty(),
            "another peer of the persona keeps no copy"
        );
        Ok(())
    }

    /// A peer says whether it keeps a copy of a space's key: it does for
    /// a space it created, as does a session of it, and not for one it
    /// never made or one another peer created over the same records.
    /// Rotating the persona without the peer forgets the copy, and the
    /// key held for the rotated persona does not count.
    #[dialog_common::test]
    async fn it_says_whether_it_holds_a_spaces_key() -> anyhow::Result<()> {
        let storage = test_storage().await;
        let credential = OpenCredential::open(unique_name("alice"))
            .perform(&test_credential_store())
            .await?;
        let peer = peer_at(&storage, &credential, "/holds").await?;
        let created = peer
            .space(unique_name("notes"))
            .create()
            .perform(&peer)
            .await?;
        assert!(peer.holds_key(&created.did()).await?);
        assert!(
            !peer
                .holds_key(&did!(
                    "did:key:z6MkhaXgBZDvotDkL5257faiztiGiC2QtKLGpbnnEGta2doK"
                ))
                .await?
        );

        let session = peer
            .session(b"holds")
            .space(peer.state())
            .allow(Subject::any())
            .await?;
        assert!(session.holds_key(&created.did()).await?);

        let other = OpenCredential::open(unique_name("bob"))
            .perform(&test_credential_store())
            .await?;
        let other = Peer::new(other)
            .space(BranchReference::from(peer.state()))
            .with(storage.clone())
            .grant(test_grant().await)
            .await?;
        assert!(!other.holds_key(&created.did()).await?);

        let custodian = test_custodian(&peer).await?;
        let persona = peer
            .state()
            .vault(PERSONA)
            .load()
            .via(&custodian)
            .perform(&peer)
            .await?;
        persona.rotate().without(peer.did()).perform(&peer).await?;
        assert!(!peer.holds_key(&created.did()).await?);
        let held = secrets::held_principal(peer.state(), &created.did(), &peer)
            .await?
            .expect("the space's key is held");
        assert_eq!(held.kind, spaces::SPACE);
        assert_eq!(held.to, peer.authority().await?);
        Ok(())
    }

    /// A space's key is kept only sealed to its persona, and the persona
    /// opens it: the key it reveals is the one the space is named by.
    #[dialog_common::test]
    async fn it_seals_a_created_spaces_key_to_its_persona() -> anyhow::Result<()> {
        let storage = test_storage().await;
        let credential = OpenCredential::open(unique_name("alice"))
            .perform(&test_credential_store())
            .await?;
        let peer = peer_at(&storage, &credential, "/sealed").await?;
        let created = peer
            .space(unique_name("notes"))
            .create()
            .perform(&peer)
            .await?;

        let sealed = spaces::sealed(peer.state(), &created.did(), &peer)
            .await?
            .expect("the space's key is kept sealed");
        // Sealed to the persona the peer acts for, opened through its
        // custodian: the peer holds no copy of the persona's key.
        let custodian = test_custodian(&peer).await?;
        let persona = peer
            .state()
            .vault(PERSONA)
            .load()
            .via(&custodian)
            .perform(&peer)
            .await?;
        let seed = persona
            .key()
            .await?
            .secret(Context::new("dialog.space/key"))
            .reveal(&SealedSecret::from_bytes(&sealed)?)
            .await?;
        let key = Ed25519Signer::import(KeyExport::Extractable(seed)).await?;
        assert_eq!(key.did(), created.did());
        Ok(())
    }

    /// A rotated persona keeps its spaces: each space's key is held
    /// sealed to the new persona, which the space delegates to, and the
    /// peer proves authority over it through the new persona alone.
    #[dialog_common::test]
    async fn it_keeps_its_spaces_across_a_rotation() -> anyhow::Result<()> {
        let storage = test_storage().await;
        let credential = OpenCredential::open(unique_name("alice"))
            .perform(&test_credential_store())
            .await?;
        let peer = peer_at(&storage, &credential, "/rotation").await?;
        let created = peer
            .space(unique_name("notes"))
            .create()
            .perform(&peer)
            .await?;
        let custodian = test_custodian(&peer).await?;
        let old = peer
            .state()
            .vault(PERSONA)
            .load()
            .via(&custodian)
            .perform(&peer)
            .await?;

        let persona = old.rotate().perform(&peer).await?;
        assert_ne!(persona.did(), old.did());
        assert_eq!(peer.authority().await?, *persona.did());

        let held = secrets::held_principal(peer.state(), &created.did(), &peer)
            .await?
            .expect("the space is still held sealed");
        assert_eq!(held.to, *persona.did());
        let seed = persona
            .key()
            .await?
            .secret(Context::new("dialog.space/key"))
            .reveal(&SealedSecret::from_bytes(&held.sealed)?)
            .await?;
        let key = Ed25519Signer::import(KeyExport::Extractable(seed)).await?;
        assert_eq!(key.did(), created.did());

        assert!(
            peer.issued_by(old.did()).await?.is_empty(),
            "the old persona's delegations are retracted"
        );
        for delegation in peer.issued_by(&created.did()).await? {
            assert_ne!(
                delegation.chain().audience(),
                old.did(),
                "the space's delegation to the old persona is retracted"
            );
        }
        let scope = Scope {
            subject: UcanSubject::Specific(created.did()),
            command: UcanCommand(vec!["archive".to_string()]),
            parameters: Parameters::default(),
        };
        Subject::from(peer.did())
            .attenuate(Access)
            .invoke(Prove::<Ucan>::new(peer.did(), scope))
            .perform(&peer)
            .await?;
        Ok(())
    }

    /// A space whose key the application holds, from before keys were
    /// sealed say, is taken into custody: its key is sealed to the
    /// persona, the space delegates to it, and the peer proves authority
    /// over it. Nothing is read out of the storage: a signing key a space
    /// still holds there is never handed to anyone.
    #[dialog_common::test]
    async fn it_adopts_a_space_key_the_application_holds() -> anyhow::Result<()> {
        let storage = test_storage().await;
        let credential = OpenCredential::open(unique_name("alice"))
            .perform(&test_credential_store())
            .await?;
        let peer = peer_at(&storage, &credential, "/adopt").await?;
        let name = unique_name("notes");

        // Created the way every space was before: its key stored in it,
        // and here in the application's hands as well.
        let key = <Ed25519Signer<Extractable> as ExtractableKey>::generate().await?;
        let signer = Ed25519Signer::import(KeyExport::Extractable(match key.export().await? {
            KeyExport::Extractable(seed) => seed,
            #[allow(unreachable_patterns)]
            _ => anyhow::bail!("not extractable"),
        }))
        .await?;
        let location = Location::new(Directory::At("/adopt".into()), name.as_str());
        Subject::from(did!("local:storage"))
            .attenuate(storage_fx::Storage)
            .attenuate(location)
            .create(Credential::Signer(SignerCredential::from(signer.clone())))
            .perform(&storage)
            .await?;

        let loaded = peer.space(name.clone()).load().perform(&peer).await?;
        assert_eq!(loaded.did(), signer.did());
        assert!(
            matches!(loaded.credential(), Credential::Verifier(_)),
            "the peer was handed a space's signing key"
        );
        assert!(
            spaces::sealed(peer.state(), &signer.did(), &peer)
                .await?
                .is_none(),
            "loading a space took custody of its key"
        );

        peer.adopt_space(key).await?;
        assert!(
            spaces::sealed(peer.state(), &signer.did(), &peer)
                .await?
                .is_some(),
            "the space's key was not sealed"
        );
        let scope = Scope {
            subject: UcanSubject::Specific(signer.did()),
            command: UcanCommand(vec!["archive".to_string()]),
            parameters: Parameters::default(),
        };
        Subject::from(peer.did())
            .attenuate(Access)
            .invoke(Prove::<Ucan>::new(peer.did(), scope))
            .perform(&peer)
            .await?;
        Ok(())
    }

    /// A repository found in the base directory, with no record of its
    /// name, is recorded the first time it is loaded.
    #[dialog_common::test]
    async fn it_records_a_name_found_in_the_base_directory() -> anyhow::Result<()> {
        let storage = test_storage().await;
        let credential = OpenCredential::open(unique_name("alice"))
            .perform(&test_credential_store())
            .await?;
        let peer = peer_at(&storage, &credential, "/base").await?;
        let name = unique_name("notes");

        // Stored where the peer looks, but never recorded.
        let location = Location::new(Directory::At("/base".into()), name.as_str());
        let repository =
            Credential::Signer(SignerCredential::from(Ed25519Signer::generate().await?));
        Subject::from(did!("local:storage"))
            .attenuate(storage_fx::Storage)
            .attenuate(location.clone())
            .create(repository.clone())
            .perform(&storage)
            .await?;

        let state = peer.state();
        assert!(
            spaces::find(state, &peer.holder(), &name, &peer)
                .await?
                .is_empty()
        );
        let loaded = peer.space(name.clone()).load().perform(&peer).await?;
        assert_eq!(loaded.did(), repository.did());
        state.refresh(&peer).await?;
        assert_eq!(
            spaces::find(state, &peer.holder(), &name, &peer).await?,
            vec![(repository.did(), location)]
        );
        Ok(())
    }

    /// A repository created under a name is opened by its DID from a new
    /// process over the same storage: nothing is mounted yet, and nothing
    /// is at the location its DID names, so it is found from where the
    /// peer recorded it.
    #[cfg(not(target_arch = "wasm32"))]
    #[dialog_common::test]
    async fn it_opens_a_recorded_repository_by_did_after_a_restart() -> anyhow::Result<()> {
        use dialog_repository::RepositoryAtExt as _;
        use dialog_storage::provider::storage::NativeSpace;

        let root = tempfile::tempdir()?;
        let base = Directory::At(root.path().to_string_lossy().into_owned());
        let name = unique_name("alice");

        let first = Storage::<NativeSpace>::default().owned_by(test_system().await.did());
        let credential = OpenCredential::open(name.clone())
            .at(base.clone())
            .perform(&CredentialStore::<NativeSpace>::default())
            .await?;
        let peer = Peer::new(credential.clone())
            .at(Location::new(base.clone(), name.clone()))
            .with(first)
            .space(Repository::from(credential.did()).branch("main"))
            .grant(test_grant().await)
            .base(base.clone())
            .await?;
        onboard(&peer).await?;
        let notes = peer.space("notes").create().perform(&peer).await?;

        let second = Storage::<NativeSpace>::default().owned_by(test_system().await.did());
        let credential = OpenCredential::load(name.clone())
            .at(base.clone())
            .perform(&CredentialStore::<NativeSpace>::default())
            .await?;
        let restarted = Peer::new(credential.clone())
            .at(Location::new(base.clone(), name))
            .with(second)
            .space(Repository::from(credential.did()).branch("main"))
            .grant(test_grant().await)
            .base(base)
            .await?;
        let branch = restarted
            .did()
            .repository(notes.did())
            .branch("main")
            .open()
            .perform(&restarted)
            .await?;
        assert_eq!(branch.subject().did(), &notes.did());
        Ok(())
    }
}
