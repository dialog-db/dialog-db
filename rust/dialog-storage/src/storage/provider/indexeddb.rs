//! IndexedDB-based storage provider for WASM environments.
//!
//! Each space maps to a single IndexedDB database whose name is derived from
//! the [`Location`](dialog_effects::storage::Location):
//!
//! - `Directory::Profile` with name "alice" -> database `"alice.profile"`
//! - `Directory::Current` with name "contacts" -> database `"contacts"`
//! - `Directory::Temp` with name "scratch" -> database `"temp.scratch"`
//!
//! Within each database, object stores are created dynamically:
//!
//! - `archive/{catalog}` - Content-addressed blob storage
//! - `memory` - Transactional memory (space/cell encoded in key)
//! - `credential` - Credential storage (address as key)
//!
//! # Connection Sharing
//!
//! Multiple `IndexedDb` instances for the same database share a single
//! connection via a thread-local pool. This is necessary because
//! [`Space`](crate::provider::space::Space) may hold the same backend
//! type in multiple fields (archive, memory, credential, certificate),
//! and having independent connections to the same database causes
//! upgrade conflicts: when one connection upgrades the schema to add a
//! new object store, the browser blocks until all other connections to
//! that database are closed.
//!
//! The pool entry is removed automatically when the last clone drops.
//!
//! # Example
//!
//! ```no_run
//! use dialog_storage::provider::IndexedDb;
//! use dialog_storage::resource::Resource;
//! use dialog_effects::storage::{Directory, Location};
//! use dialog_effects::prelude::*;
//! use dialog_common::Blake3Hash;
//!
//! # async fn example() -> anyhow::Result<()> {
//! let location = Location::new(Directory::Profile, "alice");
//! let provider = IndexedDb::open(&location).await?;
//! let digest = Blake3Hash::hash(b"hello");
//!
//! let result = dialog_capability::did!("key:z6Mk...")
//!     .archive()
//!     .catalog("index")
//!     .get(digest)
//!     .perform(&provider)
//!     .await?;
//! # Ok(())
//! # }
//! ```

mod archive;
mod certificate;
mod credential;
mod memory;

use crate::storage::idb::{Database, ObjectStore, Transaction, TransactionMode};
use futures_util::lock::Mutex;
use js_sys::{Array, Function, Promise, Reflect, Uint8Array, global};
use std::cell::RefCell;
use std::collections::{HashMap, HashSet};
use std::rc::Rc;
use wasm_bindgen::{JsCast, JsValue};
use wasm_bindgen_futures::JsFuture;

/// Convert bytes to a JS Uint8Array.
fn to_uint8array(bytes: &[u8]) -> Uint8Array {
    let array = Uint8Array::new_with_length(bytes.len() as u32);
    array.copy_from(bytes);
    array
}

/// Shared database state.
struct Connection {
    version: u32,
    stores: HashSet<String>,
    /// Shared via `Rc` so a transaction can outlive the brief connection
    /// state borrow used to start it.
    db: Rc<Database>,
}

/// Connection state shared by every provider for one database.
///
/// Object-store creation is a database version upgrade, so only one may be
/// planned at a time. The async mutex spans the version read, open, and swap;
/// waiters re-check the current schema after acquiring it.
struct SharedConnection {
    current: RefCell<Connection>,
    schema: Mutex<()>,
}

impl Connection {
    async fn open(name: &str) -> Result<Self, IndexedDbError> {
        let db = Database::open(name, None, &[])
            .await
            .map_err(|e| IndexedDbError::Database(e.to_string()))?;

        Ok(Self::over(db))
    }

    fn over(db: Database) -> Self {
        Self {
            version: db.version(),
            stores: db.store_names().into_iter().collect(),
            db: Rc::new(db),
        }
    }

    /// Returns a clone of the database handle.
    fn db(&self) -> Rc<Database> {
        self.db.clone()
    }
}

/// A handle to a named object store.
///
/// It keeps an [`IndexedDb`] clone rather than a snapshot of the current
/// [`Database`] handle. A version change may close that handle between `store()`
/// and the first request; resolving the transaction through the provider lets
/// it refresh the pooled connection before retrying.
struct StoreSession {
    provider: IndexedDb,
    store_name: String,
}

impl StoreSession {
    async fn query<F, Fut, Output, E>(&self, select: F) -> Result<Output, E>
    where
        F: FnOnce(ObjectStore) -> Fut,
        Fut: std::future::Future<Output = Result<Output, E>>,
        E: From<IndexedDbError>,
    {
        let (object_store, _transaction) = self
            .provider
            .begin_transaction(&self.store_name, TransactionMode::ReadOnly)
            .await?;

        // A read is complete once its request resolves, so it does not
        // wait on the transaction's terminal event; dropping the
        // transaction afterwards clears its handlers.
        select(object_store).await
    }

    async fn transact<F, Fut, Output, E>(&self, mutate: F) -> Result<Output, E>
    where
        F: FnOnce(ObjectStore) -> Fut,
        Fut: std::future::Future<Output = Result<Output, E>>,
        E: From<IndexedDbError>,
    {
        let (object_store, transaction) = self
            .provider
            .begin_transaction(&self.store_name, TransactionMode::ReadWrite)
            .await?;
        let result = mutate(object_store).await?;

        transaction
            .settle()
            .await
            .map_err(|e| IndexedDbError::Transaction(e.to_string()))?;

        Ok(result)
    }
}

// Thread-local connection pool. When Space holds multiple IndexedDb fields
// for the same database, they all share one Connection via this pool.
// The entry is removed when the last IndexedDb clone for that database drops.
thread_local! {
    static CONNECTIONS: RefCell<HashMap<String, Rc<SharedConnection>>> =
        RefCell::new(HashMap::new());
}

/// IndexedDB-based storage provider.
///
/// Each instance is bound to a database name derived from a
/// [`Location`](dialog_effects::storage::Location). Clones share
/// the same database connection via an internal `Rc`.
#[derive(Clone)]
pub struct IndexedDb {
    name: String,
    connection: Rc<SharedConnection>,
}

impl IndexedDb {
    /// Opens or retrieves a shared connection for the given database name.
    ///
    /// If a connection already exists in the thread-local pool, returns a
    /// clone sharing that connection. Otherwise opens a new database and
    /// registers it in the pool.
    async fn connect(name: String) -> Result<Self, IndexedDbError> {
        let existing = CONNECTIONS.with(|pool| pool.borrow().get(&name).cloned());

        let connection = match existing {
            Some(rc) => rc,
            None => {
                let conn = Connection::open(&name).await?;
                let rc = Rc::new(SharedConnection {
                    current: RefCell::new(conn),
                    schema: Mutex::new(()),
                });
                CONNECTIONS.with(|pool| {
                    pool.borrow_mut().insert(name.clone(), rc.clone());
                });
                rc
            }
        };

        Ok(Self { name, connection })
    }

    /// Add a store while the caller holds the schema lock.
    ///
    /// The lock is this context's. Another tab or worker may add a store at
    /// the same time, which leaves the version read here behind: the browser
    /// then refuses the upgrade, or opens the version the other made, without
    /// this store. Either way the schema is read again and the store added
    /// to that. Each turn follows a store someone added, so the turns end.
    async fn ensure_store_locked(&self, name: &str) -> Result<(), IndexedDbError> {
        loop {
            let (version, mut stores) = {
                let conn = self.connection.current.borrow();
                if conn.stores.contains(name) {
                    return Ok(());
                }
                (conn.version, conn.stores.clone())
            };
            stores.insert(name.to_string());

            let stores: Vec<&str> = stores.iter().map(String::as_str).collect();
            let upgraded = match Database::open(&self.name, Some(version + 1), &stores).await {
                Ok(db) => Connection::over(db),
                Err(error) => {
                    let current = Connection::open(&self.name).await?;
                    if current.version <= version {
                        return Err(IndexedDbError::Database(error.to_string()));
                    }
                    current
                }
            };
            *self.connection.current.borrow_mut() = upgraded;
        }
    }

    fn current_transaction(
        &self,
        store_name: &str,
        mode: TransactionMode,
    ) -> Result<(ObjectStore, Transaction), IndexedDbError> {
        let db = self.connection.current.borrow().db();
        let tx = db
            .transaction(&[store_name], mode)
            .map_err(|error| IndexedDbError::Transaction(error.to_string()))?;
        let store = tx
            .store(store_name)
            .map_err(|error| IndexedDbError::Store(error.to_string()))?;
        Ok((store, tx))
    }

    /// Start a transaction against the current pooled connection.
    ///
    /// A browser closes a database connection when another context upgrades
    /// its version. If opening the transaction fails, refresh the connection
    /// and schema under the per-database lock, then retry once.
    async fn begin_transaction(
        &self,
        store_name: &str,
        mode: TransactionMode,
    ) -> Result<(ObjectStore, Transaction), IndexedDbError> {
        let _schema = self.connection.schema.lock().await;
        match self.current_transaction(store_name, mode) {
            Ok(transaction) => Ok(transaction),
            Err(first_error) => {
                let refreshed = Connection::open(&self.name).await.map_err(|error| {
                    IndexedDbError::Database(format!(
                        "failed to reopen after {first_error}: {error}"
                    ))
                })?;
                *self.connection.current.borrow_mut() = refreshed;
                self.ensure_store_locked(store_name).await?;
                self.current_transaction(store_name, mode)
            }
        }
    }

    /// Gets a handle to the named object store. Upgrades the database
    /// schema if the store doesn't exist yet.
    ///
    /// The returned session resolves the current pooled connection when a
    /// transaction starts, so it does not retain a handle closed by a later
    /// version change.
    async fn store(&self, name: &str) -> Result<StoreSession, IndexedDbError> {
        // The lock spans schema inspection and any upgrade. A waiter must
        // inspect after acquiring it so concurrent additions compose instead
        // of both attempting the same database version from stale snapshots.
        let _schema = self.connection.schema.lock().await;
        self.ensure_store_locked(name).await?;
        Ok(StoreSession {
            provider: self.clone(),
            store_name: name.to_string(),
        })
    }
}

impl Drop for IndexedDb {
    fn drop(&mut self) {
        // When we're the last clone (strong_count == 2: us + pool entry),
        // remove the pool entry so the connection is closed.
        if Rc::strong_count(&self.connection) == 2 {
            let _ = CONNECTIONS.try_with(|pool| {
                pool.borrow_mut().remove(&self.name);
            });
        }
    }
}

use crate::resource::Resource;
use dialog_effects::storage::{Directory, Location};

/// Derive the IndexedDB database name for a [`Location`].
///
/// A browser has one place to keep an origin's databases, so the profile
/// and the current directory are the same place there: both name a
/// database by the location's name alone.
fn database_name(location: &Location) -> String {
    match &location.directory {
        Directory::Profile | Directory::Current => location.name.clone(),
        Directory::Temp => format!("temp.{}", location.name),
        Directory::At(path) => format!("{}/{}", path, location.name),
    }
}

/// Whether an IndexedDB database with this name currently exists.
///
/// Uses `indexedDB.databases()`, which enumerates existing databases
/// *without opening* (so it never creates one). The factory is read off
/// the global scope (`self`) rather than `window`, so it works in a
/// worker where `window` is absent.
pub(crate) async fn database_exists(name: &str) -> Result<bool, IndexedDbError> {
    let err = |m: String| IndexedDbError::Database(m);

    let scope = global();
    let factory = Reflect::get(&scope, &JsValue::from_str("indexedDB"))
        .map_err(|e| err(format!("reading global indexedDB: {e:?}")))?;
    let databases: Function = Reflect::get(&factory, &JsValue::from_str("databases"))
        .map_err(|e| err(format!("reading indexedDB.databases: {e:?}")))?
        .dyn_into()
        .map_err(|_| err("indexedDB.databases is not callable".into()))?;
    let promise: Promise = databases
        .call0(&factory)
        .map_err(|e| err(format!("calling indexedDB.databases(): {e:?}")))?
        .dyn_into()
        .map_err(|_| err("indexedDB.databases() did not return a promise".into()))?;
    let list = JsFuture::from(promise)
        .await
        .map_err(|e| err(format!("indexedDB.databases() rejected: {e:?}")))?;

    Ok(Array::from(&list).iter().any(|info| {
        Reflect::get(&info, &JsValue::from_str("name"))
            .ok()
            .and_then(|n| n.as_string())
            .as_deref()
            == Some(name)
    }))
}

#[async_trait::async_trait(?Send)]
impl Resource<Location> for IndexedDb {
    type Error = IndexedDbError;

    async fn open(location: &Location) -> Result<Self, Self::Error> {
        Self::connect(database_name(location)).await
    }

    fn is_not_found(error: &Self::Error) -> bool {
        matches!(error, IndexedDbError::NotFound(_))
    }

    /// Open an existing database, failing if it was never created.
    ///
    /// IndexedDB's `open` brings a database into being, so the base
    /// `Resource::load` (which delegates to `open`) would leak a fresh
    /// empty database on every miss. Probe `indexedDB.databases()` first
    /// and refuse when absent — creating nothing.
    async fn load(location: &Location) -> Result<Self, Self::Error> {
        let name = database_name(location);
        if !database_exists(&name).await? {
            return Err(IndexedDbError::NotFound(name));
        }
        Self::connect(name).await
    }
}

/// Errors that can occur during IndexedDB operations.
#[derive(Debug, thiserror::Error)]
pub enum IndexedDbError {
    /// Database operation failed.
    #[error("IndexedDB error: {0}")]
    Database(String),

    /// Transaction failed.
    #[error("Transaction error: {0}")]
    Transaction(String),

    /// Store operation failed.
    #[error("Store error: {0}")]
    Store(String),

    /// No database exists at the requested name (a `load` of something
    /// that was never created).
    #[error("IndexedDB database not found: {0}")]
    NotFound(String),
}

use dialog_capability::access::AuthorizeError;
use dialog_effects::credential::{CreateError, CredentialError};

impl From<IndexedDbError> for CreateError {
    fn from(error: IndexedDbError) -> Self {
        Self::Credential(error.into())
    }
}

impl From<IndexedDbError> for CredentialError {
    fn from(e: IndexedDbError) -> Self {
        Self::Storage(e.to_string())
    }
}

/// A backend failure while reading certificates is not an access decision:
/// the material needed to decide could not be fetched.
impl From<IndexedDbError> for AuthorizeError {
    fn from(e: IndexedDbError) -> Self {
        // The database failing is our machinery, not the caller's
        // material.
        Self::Unavailable {
            detail: e.to_string(),
        }
    }
}

#[cfg(test)]
mod tests {
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use super::*;
    use crate::helpers::unique_name;
    use dialog_common::Buffer;
    use std::iter;
    use wasm_bindgen::JsValue;

    #[dialog_common::test]
    async fn it_opens_new_database_with_no_stores() -> anyhow::Result<()> {
        let db = IndexedDb::connect(unique_name("new-db")).await?;
        assert!(db.connection.current.borrow().stores.is_empty());
        Ok(())
    }

    #[dialog_common::test]
    async fn it_derives_database_name_from_location() -> anyhow::Result<()> {
        // The profile directory and the current one are one place in a
        // browser: the same name is the same database in either.
        let alice = unique_name("alice");
        let profile = IndexedDb::open(&Location::new(Directory::Profile, &alice)).await?;
        assert_eq!(profile.name, alice);
        let same = IndexedDb::open(&Location::new(Directory::Current, &alice)).await?;
        assert!(Rc::ptr_eq(&profile.connection, &same.connection));

        let current = IndexedDb::open(&Location::new(Directory::Current, "contacts")).await?;
        assert_eq!(current.name, "contacts");

        let temp = IndexedDb::open(&Location::new(Directory::Temp, "scratch")).await?;
        assert_eq!(temp.name, "temp.scratch");

        Ok(())
    }

    #[dialog_common::test]
    async fn it_shares_connection_across_clones() -> anyhow::Result<()> {
        let name = unique_name("shared");
        let a = IndexedDb::connect(name.clone()).await?;
        let b = IndexedDb::connect(name).await?;

        assert!(Rc::ptr_eq(&a.connection, &b.connection));
        Ok(())
    }

    #[dialog_common::test]
    async fn it_isolates_different_databases() -> anyhow::Result<()> {
        let a = IndexedDb::connect(unique_name("iso-a")).await?;
        let b = IndexedDb::connect(unique_name("iso-b")).await?;

        assert!(!Rc::ptr_eq(&a.connection, &b.connection));
        Ok(())
    }

    #[dialog_common::test]
    async fn it_creates_store_via_upgrade() -> anyhow::Result<()> {
        let db = IndexedDb::connect(unique_name("upgrade")).await?;
        let initial_version = db.connection.current.borrow().version;

        let _store = db.store("new-store").await?;

        let conn = db.connection.current.borrow();
        assert!(conn.stores.contains("new-store"));
        assert_eq!(conn.version, initial_version + 1);

        Ok(())
    }

    #[dialog_common::test]
    async fn it_serializes_concurrent_store_upgrades() -> anyhow::Result<()> {
        let db = IndexedDb::connect(unique_name("concurrent-upgrades")).await?;

        let (left, right) = futures_util::future::join(db.store("left"), db.store("right")).await;
        left?;
        right?;

        let conn = db.connection.current.borrow();
        assert!(
            conn.stores.contains("left"),
            "concurrent upgrade lost the left store: {:?}",
            conn.stores
        );
        assert!(
            conn.stores.contains("right"),
            "concurrent upgrade lost the right store: {:?}",
            conn.stores
        );

        Ok(())
    }

    /// Another tab may add stores between this one's look at the schema and
    /// its own upgrade. Its stores and this one's are both there afterwards,
    /// whether the version this one asks for is one the other made, or lies
    /// before it.
    #[dialog_common::test]
    async fn it_adds_a_store_beside_those_another_context_adds() -> anyhow::Result<()> {
        for ahead in 1..=3 {
            let db = IndexedDb::connect(unique_name("stale-schema")).await?;
            db.store("first").await?;
            let version = db.connection.current.borrow().version;
            for at in 1..=ahead {
                let names: Vec<String> = (1..=at).map(|at| format!("theirs-{at}")).collect();
                let names: Vec<&str> = iter::once("first")
                    .chain(names.iter().map(String::as_str))
                    .collect();
                drop(
                    Database::open(&db.name, Some(version + at), &names)
                        .await
                        .expect("the other upgrade succeeds"),
                );
            }

            db.store("ours").await?;

            let mut stores: Vec<_> = Connection::open(&db.name)
                .await?
                .stores
                .into_iter()
                .collect();
            stores.sort();
            let mut expected = vec!["first".to_string(), "ours".to_string()];
            expected.extend((1..=ahead).map(|at| format!("theirs-{at}")));
            assert_eq!(stores, expected);
        }
        Ok(())
    }

    #[dialog_common::test]
    async fn it_reopens_after_an_external_version_change() -> anyhow::Result<()> {
        let db = IndexedDb::connect(unique_name("external-upgrade")).await?;
        let store = db.store("memory").await?;
        store
            .transact(|object_store| async move {
                object_store
                    .put(
                        &JsValue::from_str("test-value"),
                        Some(&JsValue::from_str("test-key")),
                    )
                    .await
                    .map_err(|error| IndexedDbError::Store(error.to_string()))
            })
            .await?;

        let (version, stores) = {
            let current = db.connection.current.borrow();
            (current.version, current.stores.clone())
        };
        let mut names: Vec<String> = stores.into_iter().collect();
        names.push("external".to_string());
        let names: Vec<&str> = names.iter().map(String::as_str).collect();
        let external = Database::open(&db.name, Some(version + 1), &names)
            .await
            .expect("external upgrade succeeds");
        drop(external);

        let store = db.store("memory").await?;
        let result: Option<JsValue> = store
            .query(|object_store| async move {
                object_store
                    .get(JsValue::from_str("test-key"))
                    .await
                    .map_err(|error| IndexedDbError::Store(error.to_string()))
            })
            .await?;

        assert_eq!(
            result.and_then(|value| value.as_string()).as_deref(),
            Some("test-value")
        );
        Ok(())
    }

    #[dialog_common::test]
    async fn it_cleans_up_pool_on_drop() -> anyhow::Result<()> {
        let name = unique_name("cleanup");

        {
            let _db = IndexedDb::connect(name.clone()).await?;
            let has_entry = CONNECTIONS.with(|pool| pool.borrow().contains_key(&name));
            assert!(has_entry, "pool should have entry while alive");
        }

        let has_entry = CONNECTIONS.with(|pool| pool.borrow().contains_key(&name));
        assert!(!has_entry, "pool should be cleaned up after drop");
        Ok(())
    }

    #[dialog_common::test]
    async fn it_performs_query_on_store() -> anyhow::Result<()> {
        let db = IndexedDb::connect(unique_name("query")).await?;
        let store = db.store("memory").await?;

        let result: Result<Option<JsValue>, IndexedDbError> = store
            .query(|object_store| async move {
                object_store
                    .get(JsValue::from_str("nonexistent"))
                    .await
                    .map_err(|e| IndexedDbError::Store(e.to_string()))
            })
            .await;

        assert!(result?.is_none());
        Ok(())
    }

    #[dialog_common::test]
    async fn it_performs_transaction_on_store() -> anyhow::Result<()> {
        let db = IndexedDb::connect(unique_name("transact")).await?;
        let store = db.store("memory").await?;

        let key = JsValue::from_str("test-key");
        let value = JsValue::from_str("test-value");
        store
            .transact(|object_store| {
                let key = key.clone();
                let value = value.clone();
                async move {
                    object_store
                        .put(&value, Some(&key))
                        .await
                        .map_err(|e| IndexedDbError::Store(e.to_string()))
                }
            })
            .await?;

        let result: Option<JsValue> = store
            .query(|object_store| async move {
                object_store
                    .get(JsValue::from_str("test-key"))
                    .await
                    .map_err(|e| IndexedDbError::Store(e.to_string()))
            })
            .await?;

        assert!(result.is_some());
        assert_eq!(result.unwrap().as_string(), Some("test-value".to_string()));
        Ok(())
    }

    #[dialog_common::test]
    async fn it_creates_expected_object_stores() -> anyhow::Result<()> {
        use dialog_capability::{Did, Subject};
        use dialog_common::Blake3Hash;
        use dialog_credentials::{Ed25519Signer, SignerCredential};
        use dialog_effects::Use;
        use dialog_effects::archive::{Archive, Catalog, Put};
        use dialog_effects::memory::{Cell, Memory, Publish, Space};
        use dialog_effects::prelude::*;
        use dialog_varsig::Principal;

        let db = IndexedDb::connect(unique_name("stores-layout")).await?;

        // Archive creates "archive/{catalog}" stores
        let subject = {
            let signer = Ed25519Signer::generate().await.unwrap();
            Subject::from(Principal::did(&signer))
        };
        let content = b"test".to_vec();
        let digest = Blake3Hash::hash(&content);

        subject
            .clone()
            .writer()
            .archive()
            .catalog("index")
            .put(Buffer::from(content))
            .perform(&db)
            .await?;

        // Memory creates "memory" store
        subject
            .clone()
            .writer()
            .memory()
            .space("local")
            .cell("head")
            .publish(b"value", None)
            .perform(&db)
            .await?;

        // Credential creates "credential" store
        let signer = Ed25519Signer::generate().await.unwrap();
        let cred = dialog_credentials::Credential::Signer(SignerCredential::from(signer.clone()));
        let did = Principal::did(&signer);
        did.credential().key("self").save(cred).perform(&db).await?;

        // Verify the store names match our expectations
        let conn = db.connection.current.borrow();
        assert!(
            conn.stores.contains("archive/index"),
            "expected archive/index store, got: {:?}",
            conn.stores
        );
        assert!(
            conn.stores.contains("memory"),
            "expected memory store, got: {:?}",
            conn.stores
        );
        assert!(
            conn.stores.contains("credential"),
            "expected credential store, got: {:?}",
            conn.stores
        );

        Ok(())
    }

    #[dialog_common::test]
    async fn it_isolates_data_across_locations() -> anyhow::Result<()> {
        use dialog_credentials::{Ed25519Signer, SignerCredential};
        use dialog_effects::prelude::*;
        use dialog_varsig::Principal;

        let db1 = IndexedDb::connect(unique_name("space1")).await?;
        let db2 = IndexedDb::connect(unique_name("space2")).await?;

        // Save credential in db1
        let signer = Ed25519Signer::generate().await.unwrap();
        let did = Principal::did(&signer);
        let cred = dialog_credentials::Credential::Signer(SignerCredential::from(signer));

        did.clone()
            .credential()
            .key("self")
            .save(cred)
            .perform(&db1)
            .await?;

        // db1 should have it
        let loaded = did
            .clone()
            .credential()
            .key("self")
            .load()
            .perform(&db1)
            .await;
        assert!(loaded.is_ok(), "db1 should have the credential");

        // db2 should NOT have it
        let missing = did.credential().key("self").load().perform(&db2).await;
        assert!(missing.is_err(), "db2 should not see db1's credential");

        Ok(())
    }
}
