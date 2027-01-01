# Dialog

Dialog is a local-first database with built-in identity, replication, and delegated access control.

## Identity

Three Ed25519 keypairs, each identified by a `did:key`:

- **Peer**: a named identity on a device. Created on first use, persists for the device lifetime.
- **Session**: a key derived from the peer's. The same peer and context always yield the same key. It acts within what the peer allowed it.
- **Persona**: who a person is across their devices, and who owns their repositories. Guarded by a custodian, such as a passkey.

Every capability invocation carries a delegation chain: `subject -> persona -> peer -> session`.

## Setup

A storage belongs to a system, and opening spaces in it takes the system's grant. The key of a peer is kept in a credential store, apart from the peer.

```rs
let storage = Storage::<VolatileSpace>::volatile().owned_by(system.did());

let credentials = CredentialStore::<VolatileSpace>::new().owned_by(system.did());
let credential = OpenCredential::open("alice").perform(&credentials).await?;
```

`.at()` says where the space of the peer's own repository lives, and makes it there the first time. The peer keeps its records in the branch given to `.space()`, here that repository's main branch:

```rs
let alice = Peer::new(credential.clone())
    .at(Location::profile("alice"))
    .space(Repository::from(credential.did()).branch("main"))
    .with(storage)
    .grant(Allowance::storage(&system))
    .build()
    .await?;
```

The first time, the peer needs a persona, which owns the repositories it opens. A custodian guards it, such as a passkey, here one more key, and it delegates to the peer on this device:

```rs
let custodian = OpenCredential::open("custodian").perform(&credentials).await?;
let persona = alice.state().vault(PERSONA).create().perform(&alice).await?;
persona.add(custodian.did()).perform(&alice).await?;
persona.delegate(alice.did()).perform(&alice).await?;
```

A session acts for the application:

```rs
let session = alice
    .session(b"my-app")
    .space(alice.state())
    .allow(Subject::any())
    .await?;
```

`Storage::default()` is the file system on native and IndexedDB on the web.

## Repository

A repository has its own keypair and branches. The same name at the same peer always yields the same identity.

Repositories are opened through the peer, by the name of their space, and a command on one is performed by a session.

```rs
let repo = alice.space("contacts")
    .open()
    .perform(&session)
    .await?;

let main = repo
    .branch("main")
    .open()
    .perform(&session)
    .await?;
```

Repository modes:

- `.open()` loads existing or creates new. Returns `Repository<Credential>`.
- `.load()` loads existing, fails if not found. Returns `Repository<Credential>`.
- `.create()` creates new, fails if exists. Returns `Repository<SignerCredential>`.

Branch modes:

- `.open()` loads existing or creates new.
- `.load()` loads existing, fails if not found.

## Writing

Data is stored as semantic triples: *the `attribute` of `entity` is `value`*.

Typed writes use `branch.transact()`. What the closure puts together is committed on the newest revision, so it runs again when another commit came first:

```rs
main
    .transact(|transaction| {
        let transaction = transaction
            .assert(Name::of(person.clone()).is("Alice"))
            .assert(Age::of(person.clone()).is(30u32));
        async move { Ok::<_, CommitError>(transaction) }
    })
    .perform(&session)
    .await?;
```

## Querying

Typed queries use concepts defined with derive macros:

```rs
#[derive(Concept, Debug, Clone)]
pub struct Employee {
    this: Entity,
    name: employee::Name,
    role: employee::Role,
}

let results: Vec<Employee> = main
    .select(Query::<Employee> {
        this: Term::var("this"),
        name: Term::var("name"),
        role: Term::var("role"),
    })
    .perform(&session)
    .try_vec()
    .await?;
```

A rule that is asserted in a transaction answers every query of the branch. One that is given to a query answers that query alone:

```rs
let results: Vec<Employee> = main
    .query()
    .with(my_rule)
    .select(Query::<Employee> { ... })
    .perform(&session)
    .try_vec()
    .await?;
```

Raw fact selection (with automatic remote fallback):

```rs
let facts = main
    .claims()
    .select(Selector::new().the("user/name".parse()?))
    .perform(&session)
    .await?
    .collect::<Vec<_>>()
    .await;
```

## Syncing

Say where a peer is reached, open the replica it holds, and set the branch's upstream. Then push and pull:

```rs
// A contact, reached at a UCAN access service
let service: Did = "did:web:access.example.com".parse()?;
contact(&service)
    .add_address(UcanAddress::new("https://access.example.com"))
    .name("origin")
    .perform(&session).await?;

// The branch of the replica that the contact holds
let upstream = contact("origin")
    .connect()
    .repository(repo.did())
    .open()
    .perform(&session).await?
    .branch("main")
    .open()
    .perform(&session).await?;
main.set_upstream(upstream).perform(&session).await?;

main.push().perform(&session).await?;
main.pull(Download::MinimalRanges).perform(&session).await?;
```

`.repository(..)` says which repository the replica is of. To pull from somebody else's, give theirs, `.repository(alice_repo.did())`.

When a branch has a remote upstream, queries automatically replicate missing blocks on demand.

If you watch a remote branch yourself instead of using `Branch::replicate`, sync the branch on every `Observation::Advanced` and `Observation::Stale` alike: a stale head is one already recorded (a push the remote refused records where the remote stands), not one the branch has taken.

## Collaboration

Access is shared through UCAN delegation: signed tokens forming a chain of trust.

The access API follows a fluent pattern: `.access().claim(&capability).delegate(audience)`.

- `repo.access()` and `alice.access()` return an `Access` handle
- `.claim()` takes anything that converts into a `Capability` (a `&repo` or a capability chain)
- `.delegate(audience_did)` produces a delegation chain on `.perform()`
- `.save(chain)` stores a received delegation under the peer

### Alice sets up a shared repo

```rs
let repo = alice.space("shared")
    .create()
    .perform(&alice_session).await?;

// Repo delegates to Alice's peer
let chain = repo.access()
    .claim(&repo)
    .delegate(alice.did())
    .perform(&alice_session)
    .await?;

// Alice saves the delegation under her peer
alice
    .access()
    .save(chain)
    .perform(&alice_session)
    .await?;

let main = repo.branch("main").open().perform(&alice_session).await?;
// `upstream` is opened as under "Syncing"
main.set_upstream(upstream).perform(&alice_session).await?;

main
    .transact(|transaction| {
        let transaction = transaction
            .assert(Name::of(person.clone()).is("Alice"));
        async move { Ok::<_, CommitError>(transaction) }
    })
    .perform(&alice_session)
    .await?;

main.push().perform(&alice_session).await?;
```

### Alice invites Bob

Alice claims her authority over the repo and re-delegates to Bob. The resulting chain includes the full proof path from the repo subject through Alice to Bob.

```rs
let chain = alice.access()
    .claim(&repo)
    .delegate(bob.did())
    .perform(&alice_session).await?;
```

Optional time bounds can constrain the delegation:

```rs
let chain = alice.access()
    .claim(&repo)
    .not_before(start)
    .expires(end)
    .delegate(bob.did())
    .perform(&alice_session).await?;
```

### Bob joins

Bob saves the delegation under his peer. This is what authorizes his session to act on Alice's repo.

```rs
bob.access().save(chain).perform(&bob_session).await?;

let bob_repo = bob.space("bob-copy")
    .open()
    .perform(&bob_session)
    .await?;

// "origin" is a contact of Bob's, added as under "Syncing"
let upstream = contact("origin")
    .connect()
    .repository(alice_repo_did) // Alice's repo
    .open()
    .perform(&bob_session).await?
    .branch("main")
    .open()
    .perform(&bob_session).await?;

let main = bob_repo.branch("main").open().perform(&bob_session).await?;
main.set_upstream(upstream).perform(&bob_session).await?;

// Pull, edit, push
main.pull(Download::MinimalRanges).perform(&bob_session).await?;

main
    .transact(|transaction| {
        let transaction = transaction
            .assert(Name::of(person.clone()).is("Bob"));
        async move { Ok::<_, CommitError>(transaction) }
    })
    .perform(&bob_session)
    .await?;

main.push().perform(&bob_session).await?;
```

Alice pulls to get Bob's changes:

```rs
main.pull(Download::MinimalRanges).perform(&session).await?;
```
