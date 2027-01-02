use crate::registry::RegistryEnv;
use crate::repository::upgrade::stamp;
use crate::{OpenRepositoryError, PeersEnv, Repository, RepositoryMemoryExt as _, UpgradeError};
use dialog_capability::{Capability, Provider};
use dialog_credentials::Credential;

use dialog_effects::memory::List;
use dialog_effects::space::{self, SpaceExt};
use dialog_effects::storage::StorageError;

/// Command to open (load-or-create) a repository.
///
/// Opening an existing repository upgrades its storage to the current
/// layout, and creating one records that layout.
///
/// Opening also opens the repository's registry branch and leaves it
/// held by the environment, so listing branches and resolving where
/// their upstreams live read a warm branch rather than opening one.
///
/// Returns `Repository<Credential>` since the loaded credential
/// may be verifier-only.
pub struct OpenRepository(pub Capability<space::Space>);

impl OpenRepository {
    /// Execute against an operator.
    pub async fn perform<Env>(self, env: &Env) -> Result<Repository, OpenRepositoryError>
    where
        Env: Provider<space::Load>
            + Provider<space::Create>
            + Provider<List>
            + RegistryEnv
            + PeersEnv,
    {
        let repository = match self.0.clone().load().perform(env).await {
            Ok(credential) => upgraded(credential, env).await?,
            // Only a name that nothing is known of is created. Any other
            // failure is of a space there is, which a new one would hide.
            Err(StorageError::NotFound(_)) => match self.0.clone().create().perform(env).await {
                Ok(credential) => {
                    let repository = Repository::from(credential);
                    stamp(&repository.subject(), env)
                        .await
                        .map_err(UpgradeError::from)?;
                    repository
                }
                // There is one after all: another process or tab made it
                // meanwhile.
                Err(StorageError::AlreadyExists(_)) => {
                    let credential = self.0.load().perform(env).await?;
                    upgraded(credential, env).await?
                }
                Err(error) => return Err(error.into()),
            },
            Err(error) => return Err(error.into()),
        };

        repository.subject().registry().open().perform(env).await?;
        Ok(repository)
    }
}

/// The repository `credential` was loaded for, its storage brought to the
/// current layout.
async fn upgraded<Env>(credential: Credential, env: &Env) -> Result<Repository, OpenRepositoryError>
where
    Env: Provider<List> + RegistryEnv + PeersEnv,
{
    let repository = Repository::from(credential);
    repository.upgrade().perform(env).await?;
    Ok(repository)
}
