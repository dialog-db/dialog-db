//! A branch's registration on the environment's routes: where its
//! subject's blocks hydrate from, as it tracks them.
//!
//! A block a replica holds by reference is not in its local archive, and
//! the archive cannot say where it is: a branch can, from what it tracks.
//! Each branch registers on the environment's [`Routes`] when it is
//! opened, so a read that misses locally is answered by the environment
//! (see [`load_or_hydrate`](super::load_or_hydrate)), from the remotes any
//! open branch of the subject tracks, without asking the branch on every
//! read where its remote is.
//!
//! Routes are per subject. Blocks are content-addressed and one catalog
//! holds a repository's, so any remote holding the subject can serve any
//! of its blocks: a miss tries the remotes every open branch of it tracks,
//! in the order they were opened, each branch's in the order it tracks
//! them (its pulls, then its pushes, then the peers it synced with once).
//!
//! What a branch tracks is kept in its tracking cell, which every sync,
//! resolution and refresh may move, through any handle of the branch. Its
//! registration follows what all of them learned ([`Tracked`]): the routes
//! are worked out again when that is at another version than they were
//! worked out at, so no write needs to re-register. They are worked out
//! only on a local miss, which already costs a round trip; a read the local
//! archive answers asks nothing here.

use std::sync::{Arc, Mutex, Weak};

use dialog_capability::{Did, Subject};
use dialog_common::Blake3Hash;
use dialog_effects::memory::Version;
use dialog_network::NetworkAddress;
pub use dialog_network::{Loan, Route as HydrationRoute, Routes, Routing, Served};

use crate::repository::branch::{Answers, Writer, fallbacks_of};
use crate::repository::memory::Cache;
use crate::{Branch, RemoteFallback, Tracking};

/// A branch's routes as last worked out, with the tracking version and
/// the count of connections they were worked out at.
type Memo = (Option<Version>, usize, Vec<HydrationRoute>);

/// Where a branch's blocks come from, as its handles know it between them.
///
/// Each handle of a branch has a tracking cell of its own, which holds what
/// that handle last read or wrote: a sync relies on it not moving under
/// it. Where a block is fetched from is no matter of the handle that asks.
/// A remote connected through one handle holds the blocks the others miss,
/// so every handle tells this what its cell is answered
/// ([`Cell::telling`](crate::Cell)), and it holds the newest of it,
/// whichever handle is open or was opened last.
#[derive(Debug, Default)]
pub(crate) struct Tracked {
    /// The newest any handle's tracking cell was answered.
    cell: Arc<Cache<Tracking>>,
    /// Which address answered last, per peer a handle connected to.
    answers: Answers,
    /// The routes, and the tracking version and the count of connections
    /// they were worked out at.
    memo: Mutex<Option<Memo>>,
}

impl Tracked {
    /// The record the branch's tracking cells tell.
    pub(crate) fn cell(&self) -> &Arc<Cache<Tracking>> {
        &self.cell
    }

    /// Which address answered last, per peer.
    pub(crate) fn answers(&self) -> &Answers {
        &self.answers
    }

    /// `answer` of the routes as the branch is now known to track them,
    /// worked out again only when that or the connections moved since.
    fn with_routes<R>(&self, host: &Subject, answer: impl FnOnce(&[HydrationRoute]) -> R) -> R {
        let connections = self
            .answers
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .len();
        let mut memo = self
            .memo
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        let current = matches!(
            memo.as_ref(),
            Some((at, count, _)) if *count == connections && self.cell.is_at(at.as_ref())
        );
        if !current {
            // One read of the cell: the routes are worked out from the
            // content of the version they are memoized under.
            let (tracked, version) = match self.cell.edition() {
                Some(edition) => (edition.content, Some(edition.version)),
                None => (Tracking::default(), None),
            };
            let routes: Vec<HydrationRoute> = fallbacks_of(&tracked, host, &self.answers)
                .iter()
                .filter_map(route_of)
                .collect();
            *memo = Some((version, connections, routes));
        }
        match memo.as_ref() {
            Some((_, _, routes)) => answer(routes),
            None => answer(&[]),
        }
    }
}

/// A branch's registration: its subject, and the writer its handles share,
/// which says where the subject's blocks live.
struct Registered {
    subject: Did,
    /// While a handle of the branch is alive this is, and the branch is
    /// open.
    writer: Weak<Writer>,
    host: Subject,
}

impl Registered {
    fn with_routes<R>(&self, answer: impl FnOnce(&[HydrationRoute]) -> R) -> R {
        match self.writer.upgrade() {
            Some(writer) => writer.tracked().with_routes(&self.host, answer),
            None => answer(&[]),
        }
    }
}

impl Routing for Registered {
    fn subject(&self) -> &Did {
        &self.subject
    }

    fn is_open(&self) -> bool {
        self.writer.strong_count() > 0
    }

    fn routes(&self) -> Vec<HydrationRoute> {
        self.with_routes(<[HydrationRoute]>::to_vec)
    }

    fn fetches(&self) -> bool {
        self.with_routes(|routes| {
            routes
                .iter()
                .any(|route| matches!(route, HydrationRoute::Remote { .. }))
        })
    }

    fn lacking(&self, block: &Blake3Hash) -> Option<Vec<HydrationRoute>> {
        let listed = self.writer.upgrade()?.held_nowhere();
        let asked = listed.asked(block)?;
        let mut routes = self.routes();
        routes.retain(|route| match route {
            HydrationRoute::Remote {
                address,
                subject: at,
            } => asked.contains(&self::address(address, at)),
            HydrationRoute::Unavailable { .. } => false,
        });
        Some(routes)
    }
}

/// Register `branch` on `routes`: while a handle of it is open, a local
/// miss of its subject's blocks hydrates from what it tracks. Another handle
/// of it changes nothing: it registers the same writer in the same place.
/// Another session of the same peer has a writer of its own and these same
/// routes: its registration stands beside this one, and ends without it.
pub(crate) fn register(routes: &Routes, branch: &Branch, writer: &Arc<Writer>) {
    let subject = branch.of().clone();
    let key = format!("{subject}:{}:{:p}", branch.name(), Arc::as_ptr(writer));
    routes.register(
        key,
        Arc::new(Registered {
            subject,
            writer: Arc::downgrade(writer),
            host: branch.subject(),
        }),
    );
}

/// What the list of what is held nowhere names a remote by: the repository
/// `subject` at `address`.
pub(crate) fn address(address: &NetworkAddress, subject: &Did) -> Blake3Hash {
    let named = serde_ipld_dagcbor::to_vec(&(address, subject));
    Blake3Hash::hash(&named.unwrap_or_else(|_| format!("{address:?} {subject}").into_bytes()))
}

/// Where `fallback` hydrates from, as a route: `None` for no remote.
pub(crate) fn route_of(fallback: &RemoteFallback) -> Option<HydrationRoute> {
    match fallback {
        RemoteFallback::None => None,
        RemoteFallback::Remote(remote) => {
            let address = remote.address();
            Some(HydrationRoute::Remote {
                address: address.address,
                subject: address.subject,
            })
        }
        RemoteFallback::Unavailable { remote, reason } => Some(HydrationRoute::Unavailable {
            remote: remote.clone(),
            reason: reason.clone(),
        }),
    }
}

/// Lend `fallback` to `routes` for `subject` until the loan is dropped (see
/// [`Routes::lend`]).
pub(crate) fn lend(routes: &Routes, subject: &Did, fallback: &RemoteFallback) -> Loan {
    routes.lend(subject, route_of(fallback))
}
