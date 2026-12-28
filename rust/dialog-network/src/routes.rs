//! Where a subject's blocks hydrate from: the routes registered on an
//! environment for it.
//!
//! A block a replica holds by reference is not in its local archive, and
//! the archive cannot say where it is. What can is whatever tracks a
//! remote for the subject (the repository layer's open branches), which
//! registers a [`Routing`] here. A read that misses locally is answered by
//! the environment from the routes registered for its subject; a read the
//! local archive answers asks nothing here.
//!
//! The registry lives in this crate, beneath both the repository layer
//! that registers routes and the operator layer that hydrates through
//! them, so the two name one type, as they do [`Hydrate`](crate::Hydrate).

use std::collections::HashSet;
use std::fmt;
use std::future::{Future, poll_fn};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock};
use std::task::Poll;

use dialog_capability::Did;
use dialog_common::{Blake3Hash, ConditionalSend, ConditionalSync, Holds, held_key};

use crate::NetworkAddress;

/// One place a subject's blocks may hydrate from.
#[derive(Debug, Clone, PartialEq)]
pub enum Route {
    /// The subject's repository at a site.
    Remote {
        /// The site.
        address: NetworkAddress,
        /// The repository's DID at that site.
        subject: Did,
    },
    /// A remote the subject's content may live at, which could not be
    /// reached when the route was worked out. A miss that finds nothing
    /// elsewhere fails naming it, rather than reading as absent.
    Unavailable {
        /// How the remote is named.
        remote: String,
        /// Why it could not be reached.
        reason: String,
    },
}

/// Something that knows where a subject's blocks live: what a registry
/// asks, on a local miss, for its subject's routes.
///
/// [`subject`](Self::subject) and [`is_open`](Self::is_open) are asked
/// under the registry's lock and must not block; [`routes`](Self::routes)
/// and [`fetches`](Self::fetches) are asked outside it, and may take locks
/// of their own, but must not register or lend while answering.
pub trait Routing: ConditionalSend + ConditionalSync {
    /// The subject whose blocks it routes.
    fn subject(&self) -> &Did;
    /// Whether it still routes: a registration whose owner is gone is
    /// passed over and dropped.
    fn is_open(&self) -> bool;
    /// Its routes, in the order to try them.
    fn routes(&self) -> Vec<Route>;
    /// Whether any of its routes is a remote to fetch from.
    fn fetches(&self) -> bool {
        self.routes()
            .iter()
            .any(|route| matches!(route, Route::Remote { .. }))
    }
    /// Whether it set `block` aside: every one of its routes was asked for
    /// it, and none holds it. Asked outside the registry's lock, as
    /// [`routes`](Self::routes) is.
    fn lacks(&self, _block: &Blake3Hash) -> bool {
        false
    }
}

#[derive(Default)]
struct Registry {
    /// The registrations, in the order they were first made, by key.
    routing: Vec<(String, Arc<dyn Routing>)>,
    /// Routes lent for the length of one operation, newest last.
    lent: Vec<(u64, Did, Route)>,
    /// The operations noting what remotes serve.
    noting: Vec<(u64, Noted)>,
}

/// The blocks each remote served, by its site and the repository there.
type Noted = Arc<Mutex<Vec<(NetworkAddress, Did, HashSet<Blake3Hash>)>>>;

/// The routes an environment hydrates its subjects' blocks from.
///
/// Held by the environment (see [`of`](Self::of)), so everything that
/// reads through it hydrates the same way. Clones share the registry.
#[derive(Clone, Default)]
pub struct Routes {
    inner: Arc<Mutex<Registry>>,
    /// How many blocks were asked of a remote.
    asked: Arc<AtomicU64>,
}

impl fmt::Debug for Routes {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let registry = self.lock();
        f.debug_struct("Routes")
            .field("routing", &registry.routing.len())
            .field("lent", &registry.lent.len())
            .finish()
    }
}

/// The key an environment holds its routes under.
const HELD: &str = "dialog.routes";

/// The key [`HELD`] names, made once: routes are looked up on every query.
fn key() -> &'static str {
    static KEY: OnceLock<String> = OnceLock::new();
    KEY.get_or_init(|| held_key::<Routes>(HELD))
}

/// Counts the routes lent and the operations noting, so each removes its
/// own.
static LOANS: AtomicU64 = AtomicU64::new(0);

impl Routes {
    /// An empty registry.
    pub fn new() -> Self {
        Self::default()
    }

    /// The routes `env` holds, an empty registry if it holds none yet. An
    /// environment that holds nothing (a bare store) gives a registry of
    /// its own to every caller, so nothing registered on it is ever found:
    /// it hydrates from nowhere.
    // A registration is `ConditionalSend`, which is nothing on wasm, where
    // everything runs on one thread: the handle held there is never sent.
    #[cfg_attr(target_arch = "wasm32", allow(clippy::arc_with_non_send_sync))]
    pub fn of<Env: Holds + ?Sized>(env: &Env) -> Self {
        env.held_or(key(), &|| Arc::new(Self::new()))
            .downcast_ref::<Self>()
            .cloned()
            .unwrap_or_default()
    }

    /// Have `env` hold these routes, in place of any it held.
    // A registration is `ConditionalSend`, which is nothing on wasm, where
    // everything runs on one thread: the handle held there is never sent.
    #[cfg_attr(target_arch = "wasm32", allow(clippy::arc_with_non_send_sync))]
    pub fn hold<Env: Holds + ?Sized>(&self, env: &Env) {
        env.hold(key().to_string(), Arc::new(self.clone()));
    }

    fn lock(&self) -> MutexGuard<'_, Registry> {
        self.inner
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
    }

    /// Register `routing` under `key`: a registration under a key already
    /// registered replaces it in its place.
    pub fn register(&self, key: String, routing: Arc<dyn Routing>) {
        let mut registry = self.lock();
        registry.routing.retain(|(_, routing)| routing.is_open());
        match registry.routing.iter_mut().find(|(known, _)| *known == key) {
            Some(entry) => entry.1 = routing,
            None => registry.routing.push((key, routing)),
        }
    }

    /// Have `subject`'s blocks hydrate from `route` too, ahead of what is
    /// registered, until the returned loan is dropped: for an operation
    /// that reads a remote's content before anything tracks that remote.
    pub fn lend(&self, subject: &Did, route: Option<Route>) -> Loan {
        let id = LOANS.fetch_add(1, Ordering::Relaxed);
        if let Some(route) = route {
            self.lock().lent.push((id, subject.clone(), route));
        }
        Loan {
            routes: self.clone(),
            id,
        }
    }

    /// Note the blocks remotes serve from now on, for as long as the
    /// returned value lives: for an operation that asks a remote later
    /// whether it holds a block, and need not when that remote served it
    /// meanwhile.
    pub fn note(&self) -> Served {
        let id = LOANS.fetch_add(1, Ordering::Relaxed);
        let noted = Noted::default();
        self.lock().noting.push((id, noted.clone()));
        Served {
            routes: self.clone(),
            id,
            noted,
        }
    }

    /// Say that a block is asked of a remote: what a hydration says before
    /// it asks.
    pub fn ask(&self) {
        self.asked.fetch_add(1, Ordering::Relaxed);
    }

    /// Wait until a block is asked of a remote, from this call on: for work
    /// that pays only beside a round trip. This wakes nobody, so it is polled
    /// together with the work that asks, after it.
    pub fn asked(&self) -> impl Future<Output = ()> + use<> {
        let asked = self.asked.clone();
        let before = asked.load(Ordering::Relaxed);
        poll_fn(move |_| match asked.load(Ordering::Relaxed) == before {
            true => Poll::Pending,
            false => Poll::Ready(()),
        })
    }

    /// Say that `subject`'s repository at `address` served `block`: what a
    /// hydration says once the remote answered it with the block. A block
    /// found in a local store or a cache was served by no remote.
    pub fn served(&self, address: &NetworkAddress, subject: &Did, block: &Blake3Hash) {
        let noting: Vec<Noted> = {
            let registry = self.lock();
            registry
                .noting
                .iter()
                .map(|(_, noted)| noted.clone())
                .collect()
        };
        for noted in noting {
            let mut noted = noted.lock().unwrap_or_else(|poison| poison.into_inner());
            let known = noted
                .iter_mut()
                .find(|(at, of, _)| at == address && of == subject);
            match known {
                Some((_, _, blocks)) => {
                    blocks.insert(block.clone());
                }
                None => noted.push((
                    address.clone(),
                    subject.clone(),
                    HashSet::from([block.clone()]),
                )),
            }
        }
    }

    /// Where a local miss of `subject`'s blocks hydrates from, in the order
    /// to try them: the routes lent for it, newest first, then the
    /// registered ones in the order they were registered. Empty when
    /// nothing is registered for it.
    pub fn to(&self, subject: &Did) -> Vec<Route> {
        let (mut routes, routing) = {
            let registry = self.lock();
            let lent: Vec<Route> = registry
                .lent
                .iter()
                .rev()
                .filter(|(_, lent, _)| lent == subject)
                .map(|(_, _, route)| route.clone())
                .collect();
            let routing: Vec<Arc<dyn Routing>> = registry
                .routing
                .iter()
                .filter(|(_, routing)| routing.subject() == subject && routing.is_open())
                .map(|(_, routing)| routing.clone())
                .collect();
            (lent, routing)
        };
        for routing in routing {
            for route in routing.routes() {
                if !routes.contains(&route) {
                    routes.push(route);
                }
            }
        }
        routes
    }

    /// The routes that need not be asked for `block`, by whoever set it
    /// aside after asking them ([`Routing::lacks`]): `None` where nobody
    /// did.
    pub fn lacking(&self, subject: &Did, block: &Blake3Hash) -> Option<Vec<Route>> {
        let routing: Vec<Arc<dyn Routing>> = {
            let registry = self.lock();
            let registered = registry.routing.iter().map(|(_, routing)| routing);
            registered
                .filter(|routing| routing.subject() == subject && routing.is_open())
                .cloned()
                .collect()
        };
        let mut lacking = routing.iter().filter(|routing| routing.lacks(block));
        let first = lacking.next()?;
        Some(lacking.fold(first.routes(), |mut routes, routing| {
            routes.extend(routing.routes());
            routes
        }))
    }

    /// Whether a local miss of `subject`'s blocks has a remote to hydrate
    /// from. Without one every block a read of it finds is local already,
    /// and warming ahead of demand has nothing to do.
    pub fn fetches(&self, subject: &Did) -> bool {
        let remote = |route: &Route| matches!(route, Route::Remote { .. });
        let routing: Vec<Arc<dyn Routing>> = {
            let registry = self.lock();
            if registry
                .lent
                .iter()
                .any(|(_, lent, route)| lent == subject && remote(route))
            {
                return true;
            }
            registry
                .routing
                .iter()
                .filter(|(_, routing)| routing.subject() == subject && routing.is_open())
                .map(|(_, routing)| routing.clone())
                .collect()
        };
        routing.iter().any(|routing| routing.fetches())
    }
}

/// A route lent to a registry (see [`Routes::lend`]), taken back when this
/// is dropped.
pub struct Loan {
    routes: Routes,
    id: u64,
}

impl Drop for Loan {
    fn drop(&mut self) {
        self.routes.lock().lent.retain(|(id, _, _)| *id != self.id);
    }
}

/// The blocks remotes served since [`Routes::note`] made this, noted until
/// it is dropped. It belongs to the operation that made it: nothing keeps
/// what it noted afterwards.
pub struct Served {
    routes: Routes,
    id: u64,
    noted: Noted,
}

impl Served {
    /// Whether `subject`'s repository at `address` served `block`.
    pub fn by(&self, address: &NetworkAddress, subject: &Did, block: &Blake3Hash) -> bool {
        let noted = self
            .noted
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        noted
            .iter()
            .any(|(at, of, blocks)| at == address && of == subject && blocks.contains(block))
    }
}

impl fmt::Debug for Served {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Served").finish_non_exhaustive()
    }
}

impl Drop for Served {
    fn drop(&mut self) {
        self.routes.lock().noting.retain(|(id, _)| *id != self.id);
    }
}

#[cfg(test)]
mod tests {
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use super::*;
    use dialog_capability::did;
    use std::task::{Context, Waker};

    struct Fixed(Did, Vec<Route>);

    impl Routing for Fixed {
        fn subject(&self) -> &Did {
            &self.0
        }
        fn is_open(&self) -> bool {
            true
        }
        fn routes(&self) -> Vec<Route> {
            self.1.clone()
        }
    }

    fn unavailable(name: &str) -> Route {
        Route::Unavailable {
            remote: name.into(),
            reason: "down".into(),
        }
    }

    /// Lent routes come first, newest first, then registrations in order,
    /// each route once; a loan dropped takes its route with it.
    #[dialog_common::test]
    fn it_orders_lent_routes_before_registered_ones() {
        let subject = did!("key:zRoutes");
        let routes = Routes::new();
        routes.register(
            "a".into(),
            Arc::new(Fixed(
                subject.clone(),
                vec![unavailable("a"), unavailable("b")],
            )),
        );
        routes.register(
            "b".into(),
            Arc::new(Fixed(
                subject.clone(),
                vec![unavailable("b"), unavailable("c")],
            )),
        );
        let loan = routes.lend(&subject, Some(unavailable("lent")));
        assert_eq!(
            routes.to(&subject),
            vec![
                unavailable("lent"),
                unavailable("a"),
                unavailable("b"),
                unavailable("c")
            ]
        );
        assert!(routes.to(&did!("key:zOther")).is_empty());
        drop(loan);
        assert_eq!(routes.to(&subject).first(), Some(&unavailable("a")));
        assert!(
            !routes.fetches(&subject),
            "an unavailable route fetches nothing"
        );
    }

    /// An operation notes what remotes served while it runs, each remote's
    /// apart, and nothing from before it or for an operation that ended.
    #[dialog_common::test]
    fn it_notes_what_each_remote_served_while_an_operation_runs() {
        let site = |bucket: &str| {
            NetworkAddress::from(
                dialog_remote_s3::Address::builder("https://s3.us-east-1.amazonaws.com")
                    .region("us-east-1")
                    .bucket(bucket)
                    .build()
                    .expect("an address"),
            )
        };
        let (one, other) = (site("one"), site("other"));
        let (subject, another) = (did!("key:zRoutes"), did!("key:zOther"));
        let [early, block] = [b"early", b"block"].map(|bytes| Blake3Hash::hash(bytes));
        let routes = Routes::new();
        routes.served(&one, &subject, &early);
        let served = routes.note();
        routes.served(&one, &subject, &block);

        assert!(served.by(&one, &subject, &block));
        assert!(!served.by(&one, &subject, &early), "served before");
        assert!(!served.by(&other, &subject, &block), "another site");
        assert!(!served.by(&one, &another, &block), "another repository");

        let later = routes.note();
        assert!(!later.by(&one, &subject, &block), "served to another");
        drop(served);
        assert_eq!(routes.lock().noting.len(), 1, "an ended one is forgotten");
    }

    #[dialog_common::test]
    fn it_waits_for_a_block_asked_after_it() {
        let routes = Routes::new();
        routes.ask();
        let mut asked = Box::pin(routes.asked());
        let mut context = Context::from_waker(Waker::noop());
        assert!(asked.as_mut().poll(&mut context).is_pending());
        // A clone shares the registry, as every reader of an environment does.
        routes.clone().ask();
        assert!(asked.as_mut().poll(&mut context).is_ready());
    }
}
