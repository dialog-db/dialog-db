//! Caching pool for address-keyed resources.

use parking_lot::RwLock;
use std::collections::HashMap;
use std::hash::Hash;

/// A pool that caches resources by address.
///
/// Callers are responsible for opening resources externally and
/// inserting them via [`Pool::insert`]. The pool provides thread-safe
/// lookup and insertion through an internal `RwLock`.
///
/// Uses `parking_lot::RwLock` for interior mutability so callers can
/// check and insert through `&self`. All lock guards are short-lived
/// and never held across `.await` points.
pub struct Pool<Address, R> {
    resources: RwLock<HashMap<Address, R>>,
}

impl<Address, R> Pool<Address, R> {
    /// Create a new empty pool.
    pub fn new() -> Self {
        Self {
            resources: RwLock::new(HashMap::new()),
        }
    }

    /// Get the number of cached resources.
    pub fn len(&self) -> usize {
        self.resources.read().len()
    }

    /// Check if the pool has no cached resources.
    pub fn is_empty(&self) -> bool {
        self.resources.read().is_empty()
    }
}

impl<Address, R> Default for Pool<Address, R> {
    fn default() -> Self {
        Self::new()
    }
}

impl<Address: Eq + Hash, R> Pool<Address, R> {
    /// Check whether the pool already contains a resource for the given address.
    pub fn contains(&self, address: &Address) -> bool {
        self.resources.read().contains_key(address)
    }

    /// Get a clone of the cached resource for the given address.
    ///
    /// Requires `R: Clone` so the value can be extracted without holding
    /// the lock. When `R` is `Arc<T>`, this is a cheap reference-count bump.
    pub fn get(&self, address: &Address) -> Option<R>
    where
        R: Clone,
    {
        self.resources.read().get(address).cloned()
    }

    /// Insert a resource for the given address, returning the old one if present.
    pub fn insert(&self, address: Address, resource: R) -> Option<R> {
        self.resources.write().insert(address, resource)
    }

    /// Keep `resource` for the given address unless the pool has one there,
    /// and return the one it has then.
    ///
    /// For a resource opened after [`get`](Self::get) found none: another
    /// caller may have opened and kept one meanwhile, and everyone has to go
    /// on with the same.
    pub fn get_or_insert(&self, address: Address, resource: R) -> R
    where
        R: Clone,
    {
        self.resources
            .write()
            .entry(address)
            .or_insert(resource)
            .clone()
    }

    /// Remove the resource for the given address, returning it if present.
    pub fn remove(&self, address: &Address) -> Option<R> {
        self.resources.write().remove(address)
    }

    /// Keep only the resources `keep` accepts.
    pub fn retain(&self, mut keep: impl FnMut(&Address, &R) -> bool) {
        self.resources
            .write()
            .retain(|address, resource| keep(address, resource));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug, Clone, PartialEq, Eq, Hash)]
    struct TestAddress(String);

    #[test]
    fn it_starts_empty() {
        let pool: Pool<TestAddress, String> = Pool::new();
        assert!(pool.is_empty());
        assert_eq!(pool.len(), 0);
    }

    #[test]
    fn it_inserts_and_checks_contains() {
        let pool: Pool<TestAddress, String> = Pool::new();

        pool.insert(TestAddress("x".into()), "hello".into());

        assert!(pool.contains(&TestAddress("x".into())));
        assert!(!pool.contains(&TestAddress("y".into())));
        assert_eq!(pool.len(), 1);
    }

    #[test]
    fn it_replaces_existing_entry() {
        let pool: Pool<TestAddress, String> = Pool::new();

        let old = pool.insert(TestAddress("x".into()), "first".into());
        assert!(old.is_none());

        let old = pool.insert(TestAddress("x".into()), "second".into());
        assert_eq!(old, Some("first".into()));
        assert_eq!(pool.len(), 1);
    }

    #[test]
    fn it_keeps_the_first_of_two_resources() {
        let pool: Pool<TestAddress, String> = Pool::new();

        let kept = pool.get_or_insert(TestAddress("x".into()), "first".into());
        assert_eq!(kept, "first");

        let kept = pool.get_or_insert(TestAddress("x".into()), "second".into());
        assert_eq!(kept, "first");
        assert_eq!(pool.get(&TestAddress("x".into())), Some("first".into()));
    }

    #[test]
    fn it_isolates_by_address() {
        let pool: Pool<TestAddress, String> = Pool::new();

        pool.insert(TestAddress("a".into()), "alpha".into());
        pool.insert(TestAddress("b".into()), "beta".into());

        assert_eq!(pool.len(), 2);
        assert!(pool.contains(&TestAddress("a".into())));
        assert!(pool.contains(&TestAddress("b".into())));
    }
}
