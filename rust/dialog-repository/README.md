# dialog-repository

A git-like interface for Dialog-DB.

Provides repositories with branches, upstreams, push/pull, and merge, but for structured data instead of files. Each repository has its own identity (keypair), named branches with revision history, and upstreams to replicate with. Information is stored as claims: `{ the, of, is }` facts where `the` is the relation, `of` is the entity and `is` is the value. Claims can be queried with typed concepts or deductive rules. The same name at the same peer always yields the same repository identity.

## Usage

```rust
use dialog_capability::Subject;
use dialog_credentials::{Ed25519Signer, SignerCredential};
use dialog_effects::storage::Location;
use dialog_identity::OpenCredential;
use dialog_peer::{Allowance, Peer, SpaceVaultExt as _};
use dialog_repository::{CommitError, Download, Repository, RepositoryExt as _, contact};
use dialog_repository::secrets::PERSONA;
use dialog_storage::provider::storage::{CredentialStore, Storage, VolatileSpace};
use dialog_varsig::{Did, Principal as _};

// The storage belongs to a system, and opening spaces in it takes the
// system's grant. `Storage::default()` is the file system on native and
// IndexedDB on the web.
let system = SignerCredential::from(Ed25519Signer::generate().await?);
let storage = Storage::<VolatileSpace>::volatile().owned_by(system.did());

// Alice's key, kept in a credential store.
let credentials = CredentialStore::<VolatileSpace>::new().owned_by(system.did());
let credential = OpenCredential::open("alice").perform(&credentials).await?;

// The peer, its own repository at `alice`, keeping its records in that
// repository's main branch.
let alice = Peer::new(credential.clone())
    .at(Location::profile("alice"))
    .space(Repository::from(credential.did()).branch("main"))
    .with(storage)
    .grant(Allowance::storage(&system))
    .build()
    .await?;

// Alice's persona: who Alice is across devices, and who owns the
// repositories. A custodian guards it, such as a passkey, here one more
// key, and it delegates to the peer on this device.
let custodian = OpenCredential::open("custodian").perform(&credentials).await?;
let persona = alice.state().vault(PERSONA).create().perform(&alice).await?;
persona.add(custodian.did()).perform(&alice).await?;
persona.delegate(alice.did()).perform(&alice).await?;

// A session scoped to this application.
let session = alice
    .session(b"my-app")
    .space(alice.state())
    .allow(Subject::any())
    .await?;

// Open or create a repository the peer holds.
let contacts = alice
    .space("contacts")
    .open()
    .perform(&session)
    .await?;

// Work with branches.
let main = contacts
    .branch("main")
    .open()
    .perform(&session)
    .await?;

// Define a concept with typed attributes.
#[derive(Concept, Debug, Clone)]
pub struct Employee {
    this: Entity,
    name: employee::Name,
    role: employee::Role,
}

// Commit data. What the closure puts together is committed on the newest
// revision: it runs again when another commit came first.
let person = Entity::new()?;
main
    .transact(|transaction| {
        let transaction = transaction
            .assert(Employee {
                this: person.clone(),
                name: employee::Name("Alice".into()),
                role: employee::Role("Engineer".into()),
            });
        async move { Ok::<_, CommitError>(transaction) }
    })
    .perform(&session)
    .await?;

// Query.
let results: Vec<Employee> = main
    .query()
    .select(Query::<Employee> {
        this: Term::var("this"),
        name: Term::var("name"),
        role: Term::var("role"),
    })
    .perform(&session)
    .try_vec()
    .await?;

// Sync through a service: a contact with an address, and the replica of
// this repository that it holds. An address is anything that converts into
// a `SiteAddress`, here a UCAN-gated access service in front of an S3
// bucket.
use dialog_remote_ucan::UcanAddress;

let service: Did = "did:web:access.example.com".parse()?;
contact(&service)
    .add_address(UcanAddress::new("https://access.example.com"))
    .name("origin")
    .perform(&session)
    .await?;

let upstream = contact("origin")
    .connect()
    .repository(contacts.did())
    .open()
    .perform(&session)
    .await?
    .branch("main")
    .open()
    .perform(&session)
    .await?;

main
    .set_upstream(upstream)
    .perform(&session)
    .await?;

main.push().perform(&session).await?;
main.pull(Download::MinimalRanges).perform(&session).await?;
```
