use crate::schema::Branch as BranchConcept;
use crate::{BranchReference, Cell, ConnectedReplica, RemoteAddress, Revision};

mod fetch;
pub use fetch::*;

mod load;
pub use load::*;

mod observe;
pub use observe::*;

mod open;
pub use open::*;

mod publish;
pub use publish::*;

mod reference;
pub use reference::*;

mod watch;
pub use watch::*;

/// A branch of a [`ConnectedReplica`], loaded.
///
/// Produced by opening or loading a [`LoadedRemoteBranchReference`].
/// Carries the already-loaded [`ConnectedReplica`] it lives at, the
/// branch capability at the remote's subject, and the two cells used
/// at runtime: the local snapshot cache and the in-memory handle to
/// the remote's revision cell used by fork-based resolve/publish.
#[derive(Debug, Clone)]
pub struct ConnectedBranch {
    /// The loaded remote repository this branch lives at (site +
    /// retained address).
    repository: ConnectedReplica,
    /// Names the branch at the remote repository's subject. Rooted at
    /// the remote repo's subject; path `memory/branch/{branch_name}`.
    branch: BranchReference,
    /// Local snapshot of the last-known remote edition. Lives under
    /// the enclosing repo's subject at
    /// `memory/remote/{name}/branch/{branch}/revision`. Primed on
    /// open/load; updated on fetch/publish.
    cache: Cell<RemoteEdition>,
    /// In-memory handle to the remote's own branch revision cell.
    /// Lives under the remote repo's subject at
    /// `memory/branch/{branch}/revision`. Reads and writes through
    /// this cell cross the network via `.fork(address.site())`.
    upstream: Cell<Revision>,
}

impl ConnectedBranch {
    /// Construct from the loaded repository + branch and the two cells.
    pub(super) fn new(
        repository: ConnectedReplica,
        branch: BranchReference,
        cache: Cell<RemoteEdition>,
        upstream: Cell<Revision>,
    ) -> Self {
        Self {
            repository,
            branch,
            cache,
            upstream,
        }
    }

    /// The loaded remote repository this branch lives at.
    pub fn repository(&self) -> &ConnectedReplica {
        &self.repository
    }

    /// The branch capability at the remote repository's subject.
    pub fn branch(&self) -> &BranchReference {
        &self.branch
    }

    /// The branch name.
    pub fn name(&self) -> &str {
        self.branch.name()
    }

    /// The branch as a concept: its entity, derived from the peer's
    /// replica and the name.
    pub fn concept(&self) -> BranchConcept {
        self.repository.replica().branch(self.name())
    }

    /// The full remote address (site + subject).
    pub fn address(&self) -> RemoteAddress {
        self.repository.address()
    }

    /// The cached remote revision, if it was resolved.
    pub fn revision(&self) -> Option<Revision> {
        self.cache.content().map(|edition| edition.content)
    }

    /// The local snapshot cache cell (holds the last-known remote
    /// edition).
    pub fn cache(&self) -> &Cell<RemoteEdition> {
        &self.cache
    }

    /// The upstream revision cell — an in-memory handle to the remote
    /// branch's own revision cell, used for fork-based resolve/publish.
    pub fn upstream(&self) -> &Cell<Revision> {
        &self.upstream
    }

    /// Fetch the latest revision from the remote.
    pub fn fetch(&self) -> FetchRemoteBranch<'_> {
        FetchRemoteBranch::new(self)
    }

    /// Publish a revision to the remote.
    pub fn publish(&self, revision: Revision) -> PublishRemoteBranch<'_> {
        PublishRemoteBranch::new(self, revision)
    }

    /// The head last recorded for the remote branch, examined: a release
    /// before heads were examined when fetched recorded any that decoded.
    pub(crate) fn recorded(&self) -> Examined {
        match self.cache.content() {
            None => Examined::Empty,
            Some(edition) => match edition.content.verify() {
                Ok(()) => Examined::Sound {
                    revision: edition.content,
                    version: Some(edition.version),
                },
                Err(error) => Examined::untaken(edition.version, None, error),
            },
        }
    }

    /// Record a head of the remote branch observed rather than fetched,
    /// if it is ahead of the head already known.
    pub fn observe(&self, edition: RemoteEdition) -> ObserveRemoteBranch<'_> {
        ObserveRemoteBranch::new(self, edition)
    }

    /// Follow the remote branch's head as it moves, recording each head
    /// that is ahead of the one known.
    pub fn watch(&self) -> WatchRemoteBranch<'_> {
        WatchRemoteBranch::new(self)
    }
}
