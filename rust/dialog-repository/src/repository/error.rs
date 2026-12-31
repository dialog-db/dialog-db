use crate::RuleError;
use crate::{Fetched, Revision, Target, TreeReference};
use dialog_capability::access::{AuthorizationFailure, AuthorizeError};
use dialog_capability::identity::IdentityError;
use dialog_common::Blake3Hash;
use dialog_corpus::{DialogCorpusError, Entity, Fact, Value};
use dialog_credentials::Ed25519SignerError;
use dialog_effects::Rejection;
use dialog_effects::archive::ArchiveError;
use dialog_effects::authority::AuthorityError;
use dialog_effects::blob::BlobError;
use dialog_effects::memory::{Current, MemoryError, Version};
use dialog_effects::peer::PeerError as ContactError;
use dialog_effects::storage::StorageError;
use dialog_query::error::FieldTypeError;
use dialog_search_tree::DialogSearchTreeError;
use dialog_storage::DialogStorageError;
use std::fmt;
use std::io;
use thiserror::Error;

/// Errors returned by the open remote branch command.
#[derive(Error, Debug)]
pub enum OpenRemoteBranchError {
    /// Resolving the local snapshot cache failed.
    #[error("Failed to resolve snapshot cache during open: {0}")]
    Resolve(#[from] ResolveError),
}

/// Errors returned by the fetch remote branch command.
#[derive(Error, Debug)]
pub enum FetchRemoteBranchError {
    /// Resolving the upstream revision from the remote failed.
    #[error("Failed to resolve upstream revision from remote: {0}")]
    Resolve(#[from] ResolveError),

    /// Persisting the fetched revision to the local cache failed.
    #[error("Failed to persist fetched revision to local cache: {0}")]
    Publish(#[from] PublishError),

    /// The remote's head is one this release does not take: another release
    /// wrote it, or it is damaged or forged. Nothing was recorded.
    #[error("The remote's head cannot be used: {0}")]
    Fact(#[from] DialogCorpusError),
}

/// Errors returned by the observe remote branch command.
#[derive(Error, Debug)]
pub enum ObserveRemoteBranchError {
    /// The observed head is not signed by its issuer.
    #[error("Observed head does not verify: {0}")]
    Fact(#[from] DialogCorpusError),

    /// Reading the head recorded in the local cache failed.
    #[error("Failed to read the recorded revision from local cache: {0}")]
    Resolve(#[from] ResolveError),

    /// Recording the observed head in the local cache failed.
    #[error("Failed to record observed revision in local cache: {0}")]
    Publish(#[from] PublishError),
}

impl From<ObserveRemoteBranchError> for PushError {
    fn from(error: ObserveRemoteBranchError) -> Self {
        match error {
            ObserveRemoteBranchError::Fact(error) => Self::Fact(error),
            ObserveRemoteBranchError::Resolve(error) => Self::Resolve(error),
            ObserveRemoteBranchError::Publish(error) => Self::Publish(error),
        }
    }
}

/// Errors a watch of a remote branch answers.
#[derive(Error, Debug)]
pub enum WatchRemoteBranchError {
    /// The remote did not follow the branch, or stopped: it cannot
    /// (`Rejection::Unsupported`), could not be reached, or refused.
    #[error("Failed to watch the remote branch: {0}")]
    Watch(#[from] MemoryError),

    /// A head the remote delivered could not be read.
    #[error("Failed to read a watched head: {0}")]
    Decode(#[from] ResolveError),

    /// A head the remote delivered could not be recorded.
    #[error("Failed to record a watched head: {0}")]
    Observe(#[from] ObserveRemoteBranchError),
}

/// What went wrong while replicating a branch or a stack. None of these end the
/// replication: it goes on, and tries again on what comes next.
#[derive(Error, Debug)]
pub enum ReplicateError {
    /// An upstream could not be opened to watch.
    #[error("Failed to open an upstream to watch: {0}")]
    Open(#[from] OpenRemoteBranchError),

    /// An upstream's head could not be watched, or a watched head not
    /// recorded.
    #[error(transparent)]
    Watch(#[from] WatchRemoteBranchError),

    /// Pulling from the upstreams failed.
    #[error(transparent)]
    Pull(#[from] PullError),

    /// Merging a durable layer of the stack two replicas wrote, or recording
    /// where its layers stand, failed. What the pull before it brought stays,
    /// and the layer is read on its newer side alone until it is merged: the
    /// replication tries again on what comes next, a tick included.
    #[error(transparent)]
    Commit(#[from] CommitError),

    /// Pushing to the upstreams failed.
    #[error(transparent)]
    Push(#[from] PushError),
}

impl ReplicateError {
    /// Whether this is refused until the branch is migrated.
    pub(crate) fn awaits_migration(&self) -> bool {
        match self {
            Self::Commit(CommitError::NeedsMigration(_)) => true,
            Self::Push(error) => error.awaits_migration(),
            _ => false,
        }
    }
}

impl PushError {
    /// Whether an upstream was refused the push until the branch is migrated.
    pub(crate) fn awaits_migration(&self) -> bool {
        match self {
            PushError::NeedsMigration { .. }
            | PushError::PublishRemoteBranch(PublishRemoteBranchError::NeedsMigration) => true,
            PushError::Partial { unreached, .. } => {
                unreached.iter().any(|(_, error)| error.awaits_migration())
            }
            _ => false,
        }
    }
}

/// Why where a contact is reached could not be learned.
#[derive(Error, Debug)]
pub enum DiscoverContactError {
    /// The contact could not be looked up or recorded.
    #[error(transparent)]
    Contact(#[from] AddAddressError),

    /// The contact is not named by a DID, so there is no document to read.
    #[error("Contact {peer} is not named by a DID")]
    NotADid {
        /// The contact's entity.
        peer: String,
    },

    /// The contact's DID document could not be read.
    #[error("Failed to discover {did}: {source}")]
    Discover {
        /// The DID discovered.
        did: String,
        /// Why it failed.
        source: dialog_did_web::ResolveError,
    },

    /// The contact's DID document names no access service.
    #[error("{did} names no access service")]
    NoAccessService {
        /// The DID discovered.
        did: String,
    },
}

/// Errors returned by the publish remote branch command.
#[derive(Error, Debug)]
pub enum PublishRemoteBranchError {
    /// Publishing the revision to the upstream failed.
    #[error("Failed to publish revision to upstream: {0}")]
    Publish(#[from] PublishError),

    /// The revision is over what an earlier release wrote, and no migration
    /// has run since ([`PushError::NeedsMigration`]). Nothing is sent.
    #[error("The revision to publish needs a migration first: run `Branch::migrate`")]
    NeedsMigration,

    /// The upstream cell has no edition after publish — this should
    /// not happen in normal operation.
    #[error("Upstream cell missing edition after publish")]
    MissingEdition,
}

/// Errors returned by the load remote branch command.
#[derive(Error, Debug)]
pub enum LoadRemoteBranchError {
    /// The remote branch has no cached revision locally (never
    /// fetched).
    #[error("Remote branch {name} not found in local cache")]
    NotFound {
        /// The branch name.
        name: String,
    },

    /// Opening the remote branch (to resolve address + cache) failed.
    #[error("Failed to open remote branch during load: {0}")]
    Open(#[from] OpenRemoteBranchError),
}

/// Attempted to use a verifier-only credential where a signer was
/// required.
#[derive(Error, Debug)]
#[error("Expected signer credential, got verifier-only")]
pub struct SignerRequiredError;

/// Errors returned by the open repository command.
#[derive(Error, Debug)]
pub enum OpenRepositoryError {
    /// Generating a new signer for the fresh repository failed.
    #[error("Failed to generate signer for new repository: {0}")]
    Signer(#[from] Ed25519SignerError),

    /// Backend storage failed during load-or-create.
    #[error("Storage failed during open: {0}")]
    Storage(#[from] StorageError),

    /// Opening the repository's registry branch failed.
    #[error("Failed to open the branch registry: {0}")]
    Registry(#[from] ResolveError),

    /// Upgrading the repository's storage to the current layout failed.
    #[error("Failed to upgrade the repository: {0}")]
    Upgrade(#[from] UpgradeError),
}

/// Errors returned by the load repository command.
#[derive(Error, Debug)]
pub enum LoadRepositoryError {
    /// Backend storage failed during load.
    #[error("Storage failed during load: {0}")]
    Storage(#[from] StorageError),

    /// Opening the repository's registry branch failed.
    #[error("Failed to open the branch registry: {0}")]
    Registry(#[from] ResolveError),

    /// Upgrading the repository's storage to the current layout failed.
    #[error("Failed to upgrade the repository: {0}")]
    Upgrade(#[from] UpgradeError),
}

/// Errors returned by the create repository command.
#[derive(Error, Debug)]
pub enum CreateRepositoryError {
    /// Generating a new signer for the repository failed.
    #[error("Failed to generate signer for new repository: {0}")]
    Signer(#[from] Ed25519SignerError),

    /// Backend storage failed during create.
    #[error("Storage failed during create: {0}")]
    Storage(#[from] StorageError),

    /// Recording the layout version of the new repository failed.
    #[error("Failed to record the new repository's version: {0}")]
    Version(#[from] PublishError),
}

/// Errors returned when connecting to a peer, or opening a branch there.
#[derive(Error, Debug)]
pub enum ConnectError {
    /// No peer is known by the name the peer was picked out by.
    #[error("No peer is named {name}")]
    NotFound {
        /// The name looked up.
        name: String,
    },

    /// More than one peer is known by the name, so it picks out none.
    #[error("More than one peer is named {name}")]
    Ambiguous {
        /// The name looked up.
        name: String,
    },

    /// The peer has no address to be reached at.
    #[error("Peer {peer} has no address to reach it at")]
    Unreachable {
        /// The peer, by name or entity.
        peer: String,
    },

    /// Local storage could not be read.
    #[error("Failed to read local storage: {0}")]
    Resolve(#[from] ResolveError),

    /// Looking the peer or branch up failed.
    #[error("Failed to look up the peer: {0}")]
    Query(String),

    /// A recorded address could not be decoded.
    #[error(transparent)]
    Peer(#[from] crate::PeerError),

    /// Opening the remote branch failed.
    #[error(transparent)]
    Open(#[from] OpenRemoteBranchError),

    /// The host could not say who it is.
    #[error(transparent)]
    Authority(#[from] AuthorityError),

    /// The host could not look the peer up or connect to it.
    #[error(transparent)]
    Contact(#[from] ContactError),
}

impl From<ConnectError> for AddAddressError {
    fn from(error: ConnectError) -> Self {
        match error {
            ConnectError::NotFound { name } => Self::NotFound { name },
            ConnectError::Ambiguous { name } => Self::Ambiguous { name },
            ConnectError::Resolve(error) => Self::Resolve(error),
            ConnectError::Peer(error) => Self::Peer(error),
            ConnectError::Authority(error) => Self::Authority(error),
            ConnectError::Contact(error) => Self::Contact(error),
            error => Self::Query(error.to_string()),
        }
    }
}

/// Errors returned when adding an address to a peer.
#[derive(Error, Debug)]
pub enum AddAddressError {
    /// No peer is known by the name the peer was picked out by.
    #[error("No peer is named {name}")]
    NotFound {
        /// The name looked up.
        name: String,
    },

    /// More than one peer is known by the name, so it picks out none.
    #[error("More than one peer is named {name}")]
    Ambiguous {
        /// The name looked up.
        name: String,
    },

    /// The registry branch could not be opened.
    #[error("Failed to read local storage: {0}")]
    Resolve(#[from] ResolveError),

    /// Looking the peer up by name failed.
    #[error("Failed to look up the peer: {0}")]
    Query(String),

    /// The address could not be encoded.
    #[error(transparent)]
    Peer(#[from] crate::PeerError),

    /// The facts could not be committed.
    #[error(transparent)]
    Commit(#[from] CommitError),

    /// The host could not say who it is.
    #[error(transparent)]
    Authority(#[from] AuthorityError),

    /// The host could not record the contact.
    #[error(transparent)]
    Contact(#[from] ContactError),
}

/// Errors returned when upgrading a repository's local storage.
#[derive(Error, Debug)]
pub enum UpgradeError {
    /// The storage was upgraded by a newer release, to a layout this one
    /// does not know. It is left alone rather than misread.
    #[error("Storage is at version {found}, newer than the {supported} this release supports")]
    Newer {
        /// The version the storage records.
        found: u32,
        /// The newest version this release knows.
        supported: u32,
    },

    /// Local storage -- the version cell, or the registry branch --
    /// could not be read.
    #[error("Failed to read local storage: {0}")]
    Resolve(#[from] ResolveError),

    /// The new version could not be recorded, possibly because another
    /// upgrade recorded one first.
    #[error("Failed to record the storage version: {0}")]
    Record(#[from] PublishError),

    /// The operator could not say who it acts for.
    #[error(transparent)]
    Authority(#[from] AuthorityError),

    /// The cells stored under a space could not be listed.
    #[error("Failed to list stored cells: {0}")]
    List(#[from] MemoryError),

    /// A remote's address could not be read from its cell.
    #[error("Failed to load remote {name}: {source}")]
    Remote {
        /// The remote name.
        name: String,
        /// Why its address cell could not be read.
        source: ResolveError,
    },

    /// A branch's upstream cell could not be read.
    #[error("Failed to read the upstreams of branch {name}: {source}")]
    Upstream {
        /// The branch name.
        name: String,
        /// Why it could not be read.
        source: ResolveError,
    },

    /// A remote's address does not name a peer.
    #[error(transparent)]
    Peer(#[from] crate::PeerError),

    /// The facts could not be committed to the registry.
    #[error(transparent)]
    Commit(#[from] CommitError),

    /// A remote could not be recorded as a contact.
    #[error(transparent)]
    Contact(#[from] AddAddressError),
}

/// Errors returned by the load branch command.
#[derive(Error, Debug)]
pub enum LoadBranchError {
    /// The branch has no revision yet (nothing to load).
    #[error("Branch {name} not found")]
    NotFound {
        /// The branch name.
        name: String,
    },

    /// Failed to resolve the branch's cells.
    #[error("Failed to resolve branch cells: {0}")]
    Resolve(#[from] ResolveError),
}

/// Errors specific to setting a branch's upstream.
#[derive(Error, Debug)]
pub enum SetUpstreamError {
    /// Upstream was set to the same branch it would advance, which
    /// would create a cycle.
    #[error("Upstream of local branch {branch} cannot be itself")]
    UpstreamIsItself {
        /// The branch name.
        branch: String,
    },

    /// The upstream is a branch of another repository on this device.
    /// A local upstream is named within its own repository, so tracking
    /// one elsewhere would track this repository's branch of that name.
    #[error("Branch {branch} cannot track {target} in another local repository")]
    ForeignLocalUpstream {
        /// The branch name.
        branch: String,
        /// The branch it was asked to track.
        target: String,
    },

    /// The operator could not say who it acts for.
    #[error(transparent)]
    Authority(#[from] AuthorityError),

    /// The registry could not be read.
    #[error("Failed to read local storage: {0}")]
    Resolve(#[from] ResolveError),

    /// The relations could not be committed to the registry.
    #[error(transparent)]
    Commit(#[from] CommitError),

    /// The branch's routes could not be brought up to date.
    #[error(transparent)]
    Upstreams(#[from] ResolveUpstreamsError),
}

/// Errors returned when resolving where a branch's upstreams live.
#[derive(Error, Debug)]
pub enum ResolveUpstreamsError {
    /// The registry or the branch's tracking cell could not be read.
    #[error("Failed to read local storage: {0}")]
    Resolve(#[from] ResolveError),

    /// The resolved routes could not be recorded.
    #[error("Failed to record resolved upstreams: {0}")]
    Publish(#[from] PublishError),

    /// The branch's tracking cell was written by other syncs faster than
    /// the routes could be laid over it, so they are not recorded.
    #[error(
        "Branch {branch}'s tracking cell kept moving: its upstreams were not recorded after {attempts} attempts"
    )]
    Contended {
        /// The branch name.
        branch: String,
        /// How many times recording them was tried.
        attempts: usize,
    },

    /// The operator could not say who it acts for.
    #[error(transparent)]
    Authority(#[from] AuthorityError),

    /// Querying the registry failed.
    #[error("Failed to query the registry: {0}")]
    Query(String),

    /// A recorded peer address could not be decoded.
    #[error(transparent)]
    Peer(#[from] crate::PeerError),

    /// The host could not connect to an upstream's peer.
    #[error(transparent)]
    Contact(#[from] ContactError),
}

impl From<dialog_query::EvaluationError> for ResolveUpstreamsError {
    fn from(error: dialog_query::EvaluationError) -> Self {
        Self::Query(error.to_string())
    }
}

impl From<FetchError> for PullError {
    fn from(error: FetchError) -> Self {
        match error {
            FetchError::BranchHasNoUpstream { branch } => Self::BranchHasNoUpstream { branch },
            FetchError::LoadBranch(error) => Self::LoadBranch(error),
            FetchError::Unreachable { upstream, reason } => Self::Unreachable { upstream, reason },
            FetchError::OpenRemoteBranch(error) => Self::OpenRemoteBranch(error),
            FetchError::FetchRemoteBranch(error) => Self::FetchRemoteBranch(error),
            FetchError::Upstreams(error) => Self::Upstreams(error),
            FetchError::Partial { unreached, .. } => Self::Partial {
                landed: None,
                unreached: unreached
                    .into_iter()
                    .map(|(target, error)| (target, error.into()))
                    .collect(),
            },
        }
    }
}

/// Errors specific to a branch fetch operation.
#[derive(Error, Debug)]
pub enum FetchError {
    /// Some upstreams were fetched and some could not be: what was
    /// fetched, and why each of the rest failed.
    #[error("{} of the upstreams could not be fetched", unreached.len())]
    Partial {
        /// What the reachable upstreams were at.
        fetched: Vec<Fetched>,
        /// Each upstream that failed, and how.
        unreached: Vec<(Target, FetchError)>,
    },

    /// Branch has no configured upstream to fetch from.
    #[error("Branch {branch} has no upstream to fetch from")]
    BranchHasNoUpstream {
        /// The local branch with no configured upstream.
        branch: String,
    },

    /// Loading the local upstream branch failed.
    #[error("Failed to load upstream branch: {0}")]
    LoadBranch(#[from] LoadBranchError),

    /// An upstream's peer could not be resolved, so it cannot be reached.
    #[error("Upstream {upstream} is unreachable: {reason}")]
    Unreachable {
        /// The upstream branch entity.
        upstream: String,
        /// Why its peer could not be resolved.
        reason: String,
    },

    /// Opening the remote branch failed.
    #[error("Failed to open remote branch: {0}")]
    OpenRemoteBranch(#[from] OpenRemoteBranchError),

    /// Fetching from the remote failed.
    #[error("Failed to fetch from remote: {0}")]
    FetchRemoteBranch(#[from] FetchRemoteBranchError),

    /// The branch's upstreams could not be resolved.
    #[error(transparent)]
    Upstreams(#[from] ResolveUpstreamsError),
}

/// A commit whose rules did not settle, by the rule it installs that keeps them
/// firing. Its text names none of them: whoever wrote the rule wrote no
/// identity.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Divergence {
    /// How many rounds ran.
    pub rounds: u32,
    /// The rule the commit installs, where it is known which.
    pub rule: Option<Entity>,
    /// The rules it keeps firing and that keep firing it, a peer's among
    /// them. None where it fires itself.
    pub beside: Vec<Entity>,
}

impl fmt::Display for Divergence {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "Inductive rules did not settle within {} rounds",
            self.rounds
        )?;
        f.write_str(match (&self.rule, self.beside.len()) {
            (Some(_), 1) => {
                ": a rule this commit installs and another keep firing one another. One of them \
                 has to let what the other wrote stand"
            }
            (Some(_), 2..) => {
                ": a rule this commit installs and others keep firing one another. One of them has \
                 to let what the others wrote stand"
            }
            _ => {
                ". A rule that writes a new value over one it reads, as one that counts by adding \
                 one, has to read a command, or be a rule that counts"
            }
        })
    }
}

/// Errors specific to a commit operation.
#[derive(Error, Debug)]
pub enum CommitError {
    /// A search-tree operation during commit failed.
    #[error("Tree operation failed during commit: {0}")]
    Tree(#[from] DialogSearchTreeError),

    /// A fact decode during commit failed.
    #[error("Fact decode failed during commit: {0}")]
    Fact(#[from] DialogCorpusError),

    /// Identifying the current authority for the new revision failed.
    #[error("Failed to identify authority for commit: {0}")]
    Authority(#[from] AuthorityError),

    /// Publishing the new revision failed.
    #[error("Failed to publish new revision: {0}")]
    Publish(#[from] PublishError),

    /// Ingesting a blob's bytes into the store failed.
    #[error("Blob ingest failed during write: {0}")]
    Blob(#[from] BlobError),

    /// A cell resolve during commit failed.
    #[error("Failed to resolve during commit: {0}")]
    Resolve(#[from] ResolveError),

    /// The commit writes a rule body (`dialog.rule/source`) that is no
    /// rule this release reads as it stands under its entity: bytes that
    /// are no body, a body that does not compile, one in a format this
    /// release does not read as it stands, or one stored under an entity
    /// it does not hash to. Nothing is written. A rule installed through
    /// the API compiles before it is written; this refuses one written as
    /// a plain fact.
    #[error("the rule {rule} does not compile here: {reason}")]
    InvalidRule {
        /// The entity the body was written under.
        rule: Entity,
        /// Why it is no rule here.
        reason: RuleError,
    },

    /// Commit-time induction still emitted novelty or transients after
    /// the round bound — a self-feeding cascade (e.g. a transient
    /// ping-pong between two rules, or an unguarded rule deriving from
    /// its own durable output) — through a rule the commit installs
    /// itself. A rule an earlier commit installed, this replica's or a
    /// peer's, is set aside instead and reported under
    /// `dialog.rule/set-aside`, and the commit lands.
    #[error("{0}")]
    InductionDivergence(Box<Divergence>),

    /// An effect the commit installs acted on facts that meet it still, with
    /// the same values, once the commit has settled: it would act on them
    /// again for good. An effect an earlier commit installed, this replica's
    /// or a peer's, is set aside for that match alone and reported under
    /// `dialog.rule/set-aside`, and the commit lands.
    #[error(
        "the rule {effect} acted on {}, and what it reads holds as before. A rule that writes has to \
         end what it acts on: retract a fact it reads, or say in an `unless` when nothing is \
         left to do. A fact that should hold only while others do is deduced, not asserted", said(.held)
    )]
    EffectHolds {
        /// The effect.
        effect: Entity,
        /// The facts it fires on, of one match.
        held: Vec<Fact>,
    },

    /// Evaluating or loading an inductive rule during commit failed.
    #[error("Commit-time induction failed: {0}")]
    Induction(String),

    /// A rule's head wrote an entry of a keyed collection under a key
    /// that is not one of that collection's: no name for a dictionary,
    /// no position for a sequence
    /// ([`FieldTypeError::KeyShape`]).
    #[error("the rule {rule} files an entry under a key its collection cannot hold: {error}")]
    Key {
        /// The rule's identity ([`InductiveRule::this`](dialog_query::rule::InductiveRule::this)).
        /// A stored rule runs in its canonical spelling, which keeps none
        /// of its author's field names; the collection's domain, in
        /// `error`, says which field it was.
        rule: Entity,
        /// Why the key is not the collection's.
        error: FieldTypeError,
    },

    /// A retraction written into a durable layer whose newest claim reads
    /// has to read a block of an older claim's tree, one the write would
    /// be minted beside and which may hold the fact, that this replica
    /// does not hold and no remote it reaches serves now. A tree minted
    /// beside another holds no retraction of what that one holds, so
    /// landed there the retraction would take nothing out, and the fact
    /// would be back at the next merge. A retraction that cannot read the
    /// tree the layer stands at, its newest claim, is refused as any
    /// write into it is, with [`CommitError::LayerUnread`]. The commit is
    /// refused, every time it is run, until the block reads, and nothing
    /// is written, the rest of the commit included. This is not the signal to run the commit
    /// again ([`PublishError::VersionMismatch`]): run again, it meets the
    /// same block.
    #[error("A retraction in {layer} cannot read the tree {tree} it retracts from: {reason}")]
    RetractionUnread {
        /// The durable layer the retraction is written into.
        layer: Entity,
        /// The tree the retraction has to read.
        tree: TreeReference,
        /// What could not be read: the read's error, naming the block.
        reason: String,
    },

    /// A write into a durable layer whose newest claim names a tree this
    /// replica cannot read: its blocks are not held here and no store it
    /// reaches serves them now, or they do not read. The layer stands at
    /// that claim, and a write builds on where the layer stands, so it is
    /// refused and nothing is written, the rest of the commit included,
    /// until the tree reads. It is never built on an older claim or
    /// beside the unread one. An assertion and a retraction are refused
    /// alike, on the first run and every run after it, whatever ran
    /// before, and so is one whose rule, fired by the write, meets the
    /// tree first; a commit that writes nothing into the layer, whose
    /// rule reads it, fails with [`DialogCorpusError::UnreadLayer`]
    /// inside [`CommitError::Fact`].
    #[error("A write into {layer} cannot read the tree {tree} the layer stands at: {reason}")]
    LayerUnread {
        /// The durable layer written into.
        layer: Entity,
        /// The tree its newest claim names.
        tree: TreeReference,
        /// What could not be read, naming the block.
        reason: String,
    },

    /// A write succeeding a claim under cardinality one could not
    /// read the claims of its cell to elect the one it succeeds.
    #[error("Succession failed: {0}")]
    Succession(String),

    /// The branch stores its data the way an earlier release laid it
    /// out, and this release does not write into such a tree. Run
    /// [`Branch::migrate`](crate::Branch::migrate) first.
    #[error("The branch must be migrated before it is written: {0}")]
    NeedsMigration(String),

    /// Reading the registry for what a write replaces failed.
    #[error("Failed to read the registry: {0}")]
    Registry(String),

    /// An amend had nothing it could amend: no staged revision, or one
    /// minted by another issuer.
    #[error("Cannot amend: {0}")]
    Amend(String),

    /// A write was attempted through a reference to a snapshot.
    ///
    /// A snapshot holds its revision by value, so nothing reached
    /// through `&Snapshot` can advance it. Blob writes and retractions
    /// through [`Snapshot::blobs`](crate::Snapshot::blobs) land here;
    /// advance the snapshot by consuming it instead, through
    /// [`Snapshot::transaction`](crate::Snapshot::transaction) or
    /// [`Snapshot::commit`](crate::Snapshot::commit).
    #[error("A snapshot cannot be advanced through a reference; transact it instead")]
    Detached,

    /// A placement declaration carries a value that is not a layer, or a
    /// layer declaration one a stack cannot build: a `dialog.layer/type`
    /// that names no layer type, a durable layer not named
    /// `memory:<name>`, or a channel asked for by a name that is not
    /// `channel:<name>` ([`Stack::channel`](crate::Stack::channel)).
    #[error("Placement of {attribute} names no layer: {value}")]
    InvalidPlacement {
        /// The attribute declared, such as `dialog.layer/type of <layer>`.
        attribute: String,
        /// The value found.
        value: String,
    },

    /// A write is placed on a layer there is nowhere to land: a durable
    /// layer, `memory:<name>`, the primary declares nowhere, or a named
    /// session layer written on a branch alone, which holds no session
    /// layer but its own `session:`.
    #[error("Attribute {attribute} is placed on layer {layer}, which this stack does not hold")]
    UnboundLayer {
        /// The attribute written.
        attribute: String,
        /// The layer its placement names.
        layer: String,
    },

    /// A rule being installed names a layer (`in:`) whose name is no
    /// layer: its scheme is none of `memory:`, `session:` and
    /// `channel:`. Refused before anything is written.
    #[error(
        "Rule {rule} names {layer}, which is no layer: a layer is memory:, session: or channel:"
    )]
    UnknownLayer {
        /// The rule's entity.
        rule: Entity,
        /// The layer it names.
        layer: Entity,
    },

    /// An inductive rule fired with the layer one of its head fields is
    /// written in (`in: ?layer`) bound to no entity: text naming a
    /// layer, a number, or nothing. A layer is an entity, so there is
    /// no layer to write the field into. The firing is set aside and reported
    /// under `dialog.rule/set-aside`, and this is the reason it gives, but one
    /// that answers a command refuses the commit
    /// ([`CommandUnanswered`](Self::CommandUnanswered)).
    #[error(
        "Rule {rule} writes {attribute} into the layer its body bound to {value}, which is no entity"
    )]
    HeadLayerNotEntity {
        /// The rule that fired.
        rule: Entity,
        /// The attribute its head writes.
        attribute: String,
        /// What the body bound the layer to.
        value: String,
    },

    /// An inductive rule fired with the key of a keyed head entry bound to
    /// a value of no text type: a key is the name half of the attribute
    /// the entry is written under, and a number names none. The
    /// firing is set aside and reported under `dialog.rule/set-aside`, and this
    /// is the reason it gives, but one that answers a command refuses the
    /// commit ([`CommandUnanswered`](Self::CommandUnanswered)).
    #[error("Rule {rule} writes an entry of {attribute} keyed by {value}, and a key is text")]
    HeadKeyNotText {
        /// The rule that fired.
        rule: Entity,
        /// The collection its head writes.
        attribute: String,
        /// What the body bound the key to.
        value: String,
    },

    /// A rule that answers a command the commit sends cannot write what it
    /// answers it with: a key its collection cannot hold, or a layer there
    /// is none of, that the command gives or the rule writes out. Another rule
    /// may take away for the same command what this one was to put elsewhere,
    /// so nothing of the commit is written. Without a command, or for a key or
    /// a layer that a stored fact gives, which may be a peer's, a rule that
    /// cannot write is set aside instead, and reported under
    /// `dialog.rule/set-aside`.
    #[error("nothing of the command was written, as the rule {rule} cannot answer it: {reason}")]
    CommandUnanswered {
        /// The rule that fired.
        rule: Entity,
        /// Why it cannot write: [`Key`](Self::Key),
        /// [`HeadKeyNotText`](Self::HeadKeyNotText),
        /// [`HeadLayerNotEntity`](Self::HeadLayerNotEntity) or
        /// [`UnboundLayer`](Self::UnboundLayer).
        #[source]
        reason: Box<CommitError>,
    },

    /// A [`Backup`](crate::Backup) restored on a branch other than the
    /// one whose stack took it ([`OpenStack::restore`](crate::OpenStack::restore)).
    /// Refused before any layer is built: nothing is read or written.
    #[error("A backup of branch {backup} cannot be restored on branch {branch}")]
    ForeignBackup {
        /// The branch entity the backup was taken of.
        backup: String,
        /// The branch entity of the stack it was restored on.
        branch: String,
    },

    /// A read the transaction made failed with what the rules or the data
    /// it read raise, the store aside: one the body of a
    /// [`Stack::transact`](crate::Stack::transact) made through the stack,
    /// which writes nothing. A write settled against what rules derive of
    /// its cell never fails with one: the rules are set aside for it and
    /// reported, or, for a write an inductive rule makes, the match that
    /// makes it.
    #[error("A read the transaction made failed: {0}")]
    Read(#[from] dialog_query::EvaluationError),

    /// The body of a [`Stack::transact`](crate::Stack::transact) gave
    /// up, for the reason it gives: the transaction writes nothing.
    #[error("The transaction's body gave up: {0}")]
    Aborted(String),
}

/// Errors specific to a pull operation.
#[derive(Error, Debug)]
pub enum PullError {
    /// Some upstreams were pulled and some could not be: the head the
    /// reachable ones left, and why each of the rest failed.
    #[error("{} of the upstreams could not be pulled", unreached.len())]
    Partial {
        /// The head the pulls that landed left, if any brought anything.
        landed: Option<Box<Revision>>,
        /// Each upstream that failed, and how.
        unreached: Vec<(Target, PullError)>,
    },

    /// The upstream's head is one no release can use, and this branch never
    /// synced with a sound one of it, so what it led to is not here. The head
    /// is set aside ([`Branch::heads_set_aside`](crate::Branch::heads_set_aside)).
    /// A replica that did sync with the upstream puts a sound head back when it
    /// next pushes.
    #[error(
        "Branch {branch} got nothing from {upstream}: the head there is damaged ({reason}), and this device never synced with a sound one, so it cannot put it right. To mend it, sync a device that did sync with {upstream} before. If there is none left, push with `replacing_damaged_head()`: the branch there then holds only what this device has, and what others alone had pushed is given up"
    )]
    DamagedHead {
        /// The local branch.
        branch: String,
        /// The upstream whose head it is.
        upstream: Target,
        /// What is wrong with the head.
        reason: String,
    },

    /// The branch holds facts that were written with the remote away, over
    /// whatever may stand there, and what does could not be read. That comes
    /// before anything is merged into the branch or taken from it. Nothing
    /// was moved, and the same pull may succeed once the remote answers (see
    /// [`unfetched`](Self::unfetched)).
    #[error(
        "Branch {branch} is not merged: {facts} was written with the remote away, and what stood there before cannot be read yet: {reason}"
    )]
    Unsettled {
        /// The branch that wrote them: the one that pulls, or one of this
        /// device that it pulls from.
        branch: String,
        /// The entities and relations written, the first few.
        facts: String,
        /// Why what stood there does not read.
        reason: DialogCorpusError,
    },

    /// Branch has no configured upstream to pull from.
    #[error("Branch {branch} has no upstream to pull from")]
    BranchHasNoUpstream {
        /// The local branch with no configured upstream.
        branch: String,
    },

    /// Pull targeted the branch itself.
    #[error("Branch {branch} cannot pull from itself")]
    UpstreamIsItself {
        /// The branch name.
        branch: String,
    },

    /// Loading the local upstream branch failed.
    #[error("Failed to load upstream branch: {0}")]
    LoadBranch(#[from] LoadBranchError),

    /// An upstream's peer could not be resolved, so it cannot be reached.
    #[error("Upstream {upstream} is unreachable: {reason}")]
    Unreachable {
        /// The upstream branch entity.
        upstream: String,
        /// Why its peer could not be resolved.
        reason: String,
    },

    /// Opening the remote branch failed.
    #[error("Failed to open remote branch: {0}")]
    OpenRemoteBranch(#[from] OpenRemoteBranchError),

    /// Fetching the upstream revision from the remote failed.
    #[error("Failed to fetch from remote: {0}")]
    FetchRemoteBranch(#[from] FetchRemoteBranchError),

    /// A cell publish during pull failed.
    #[error("Failed to publish merged revision: {0}")]
    Publish(#[from] PublishError),

    /// A cell resolve during pull failed.
    #[error("Failed to resolve during pull: {0}")]
    Resolve(#[from] ResolveError),

    /// Identifying the current authority for the merge revision failed.
    #[error("Failed to identify authority for merge: {0}")]
    Authority(#[from] AuthorityError),

    /// A search-tree operation during pull failed.
    #[error("Tree operation failed during pull: {0}")]
    Tree(#[from] DialogSearchTreeError),

    /// Streaming a block during replication failed.
    #[error("Block streaming failed during pull: {0}")]
    Storage(#[from] DialogStorageError),

    /// A fact decode during pull failed.
    #[error("Fact decode failed during pull: {0}")]
    Fact(#[from] DialogCorpusError),

    /// Materializing the adopted head after the pull failed
    /// ([`Pull::download`](crate::Pull::download)).
    #[error("Download after pull failed: {0}")]
    Download(#[from] DownloadError),

    /// The upstream's head and this branch's hold different commits under one
    /// version. Two replicas wrote with one key on one branch, a backup
    /// restored on a second machine and its original, say, and each minted
    /// the same versions for commits of its own: at the two heads (#705), or
    /// below them (#1832), and then the upstream's head can be another
    /// writer's that merged them. Every context that holds one of two such
    /// commits claims the other, so neither head can be merged into the other
    /// without dropping a write; the pull is refused and writes nothing (see
    /// [`PushError::WriterRacedItself`]). One key's writers must write
    /// one at a time; concurrent writers each need a key of their own.
    /// To recover, drop this head's write: pull the upstream into a
    /// replica that has not written, and write again there.
    #[error(
        "Branch {branch}'s head {}@{} and the upstream's {}@{} hold different commits under one \
         version, so two replicas wrote with one key (ours {:?}, theirs {:?}). One key must not \
         write concurrently from two replicas; give each writer its own key",
        .ours.edition, .ours.origin(), .theirs.edition, .theirs.origin(), .ours.tree, .theirs.tree
    )]
    WriterRacedItself {
        /// The local branch whose pull was refused.
        branch: String,
        /// This branch's head.
        ours: Box<Revision>,
        /// The upstream's head.
        theirs: Box<Revision>,
    },

    /// The head the pull would adopt points the durable layer `layer` at
    /// `tree`, and the pull could not bring that tree as its
    /// [`Download`](crate::Download) asks: no store the pull reaches holds
    /// it, or a read of it failed. The pull follows its download for every
    /// tree it adopts, the head's and each pointed one's, so it fails and
    /// nothing moves: no head, cell or layer state.
    /// [`Download::MinimalRanges`](crate::Download::MinimalRanges) brings
    /// no tree and is never refused this way.
    #[error(
        "The tree {tree:?} the upstream points layer {layer} at could not be brought: {reason}"
    )]
    Unbrought {
        /// The durable layer the adopted head points.
        layer: Entity,
        /// The tree the pointer names.
        tree: TreeReference,
        /// Why the download of the tree failed, naming the block, blob or
        /// value it could not bring.
        reason: Box<DownloadError>,
    },

    /// The branch's upstreams could not be resolved.
    #[error(transparent)]
    Upstreams(#[from] ResolveUpstreamsError),
}

/// Errors specific to a push operation.
#[derive(Error, Debug)]
pub enum PushError {
    /// Some upstreams were pushed to and some could not be: what the
    /// pushes that landed pushed, and why each of the rest failed.
    #[error("{} of the upstreams could not be pushed to", unreached.len())]
    Partial {
        /// The revision pushed, if any push had anything to push.
        pushed: Option<Box<Revision>>,
        /// Each upstream that failed, and how.
        unreached: Vec<(Target, PushError)>,
    },

    /// The upstream's head is one no release can use, and this branch never
    /// synced with a sound one of it. Replacing it would leave nothing at the
    /// upstream that leads to what others pushed there, so nothing was
    /// written. A replica that did sync with the upstream replaces the head
    /// with a push of its own; where there is none, a push made with
    /// [`Push::replacing_damaged_head`](crate::Push::replacing_damaged_head)
    /// does.
    #[error(
        "Branch {branch} is not pushed to {upstream}: the head there is damaged ({reason}), and this device never synced with a sound one, so a push would cut off what others pushed. To mend it, sync a device that did sync with {upstream} before. If there is none left, push with `replacing_damaged_head()`: the branch there then holds only what this device has, and what others alone had pushed is given up"
    )]
    DamagedHead {
        /// The local branch whose push was refused.
        branch: String,
        /// The upstream whose head it is.
        upstream: Target,
        /// What is wrong with the head.
        reason: String,
    },

    /// Branch has no configured upstream to push to.
    #[error("Branch {branch} has no upstream")]
    BranchHasNoUpstream {
        /// The local branch with no configured upstream.
        branch: String,
    },

    /// The branch holds what an earlier release wrote and has yet to be
    /// migrated, for which a commit on it is refused too
    /// ([`CommitError::NeedsMigration`]). Nothing is sent. Run
    /// [`Branch::migrate`](crate::Branch::migrate) first.
    #[error("Branch {branch} must be migrated before it is pushed")]
    NeedsMigration {
        /// The local branch.
        branch: String,
    },

    /// Push targeted the branch itself.
    #[error("Branch {branch} cannot push to itself")]
    UpstreamIsItself {
        /// The branch name.
        branch: String,
    },

    /// Push was rejected because the upstream has advanced since the
    /// last sync, or because the local head does not hold the upstream's
    /// head, as after a reset to an older revision, so publishing it would
    /// move the upstream back. The local branch must integrate upstream
    /// changes (e.g. via `pull`) before pushing again. In the second case
    /// `expected` and `actual` can name the same tree.
    #[error(
        "Non-fast-forward push of branch {branch}: expected upstream tree {expected:?}, found {actual:?}"
    )]
    NonFastForward {
        /// The local branch whose push was rejected.
        branch: String,
        /// The tree we recorded as the upstream's last-known state
        /// (the divergence point), `None` before any sync.
        expected: Option<TreeReference>,
        /// The tree the upstream is actually at now, `None` for an
        /// upstream with no revision.
        actual: Option<TreeReference>,
    },

    /// A cell publish during push failed.
    #[error("Failed to publish during push: {0}")]
    Publish(#[from] PublishError),

    /// A cell resolve during push failed.
    #[error("Failed to resolve during push: {0}")]
    Resolve(#[from] ResolveError),

    /// An upstream's peer could not be resolved, so it cannot be reached.
    #[error("Upstream {upstream} is unreachable: {reason}")]
    Unreachable {
        /// The upstream branch entity.
        upstream: String,
        /// Why its peer could not be resolved.
        reason: String,
    },

    /// A tree a pointer claim of the head names has content no store the
    /// push can ask holds: not this replica, not the target, not any
    /// tracked remote. The head is not published to that upstream, and
    /// nothing of the tree above that content lands there, so the
    /// upstream holds no block of the tree without every block under
    /// it. Pushes to other upstreams are not held back
    /// ([`PushError::Partial`]).
    #[error("The tree {tree:?} that a claim of layer {layer} names cannot be carried: {reason}")]
    Uncarried {
        /// The durable layer the claim points.
        layer: Entity,
        /// The tree the claim names.
        tree: TreeReference,
        /// What could not be found, naming the block, blob or value.
        reason: String,
    },

    /// Loading a local upstream branch during push failed. Push walks
    /// local upstream entries to attribute by-reference content to the
    /// remotes it actually came from.
    #[error("Failed to load local upstream branch during push: {0}")]
    LoadBranch(#[from] LoadBranchError),

    /// Opening the remote branch failed.
    #[error("Failed to open remote branch during push: {0}")]
    OpenRemoteBranch(#[from] OpenRemoteBranchError),

    /// Fetching the upstream revision from the remote failed.
    #[error("Failed to fetch upstream during push: {0}")]
    FetchRemoteBranch(#[from] FetchRemoteBranchError),

    /// What was written with the remote away could not be settled, which comes
    /// before anything leaves the device. Nothing is pushed.
    #[error("Failed to settle what was written with the remote away: {0}")]
    Unsettled(#[source] Box<PullError>),

    /// A migration was to be pushed ahead of the branch, which holds facts that
    /// were written with the remote away and that no sync has settled since.
    /// Nothing is sent and the branch stays as it is. A pull settles them, so
    /// `migrate().sync()` on the [branch](crate::Branch::migrate) goes through, or a pull and
    /// another migration.
    #[error(
        "The migration of branch {branch} is not pushed: the branch holds facts written with the remote away that are not settled yet. Nothing was sent. Sync the migration again, or pull and begin another"
    )]
    UnsettledMigration {
        /// The branch the migration was begun on.
        branch: String,
    },

    /// Publishing the revision to the remote upstream failed.
    #[error("Failed to publish to remote upstream: {0}")]
    PublishRemoteBranch(#[from] PublishRemoteBranchError),

    /// Uploading novel blocks to the remote archive failed.
    #[error("Failed to upload novel blocks: {0}")]
    Upload(#[from] UploadError),

    /// A search-tree operation during push failed.
    #[error("Tree operation failed during push: {0}")]
    Tree(#[from] DialogSearchTreeError),

    /// Reading the blob differential or a blob record from the index failed.
    #[error("Fact operation failed during push: {0}")]
    Fact(#[from] DialogCorpusError),

    /// Shipping a newly-referenced blob to the remote failed.
    #[error("Blob operation failed during push: {0}")]
    Blob(#[from] BlobError),

    /// Reading a spilled value block from the local archive during push failed.
    #[error("Storage operation failed during push: {0}")]
    Storage(#[from] DialogStorageError),

    /// A remote archive operation (e.g. writing a spilled value block) during
    /// push failed.
    #[error("Remote archive operation failed during push: {0}")]
    Archive(#[from] ArchiveError),

    /// The upstream's head is another revision under the version of this
    /// branch's own head (#705): a replica writing with this branch's key
    /// built on the same head as this one and minted the same version over
    /// another tree. Publishing this head would replace the other and drop
    /// its write; the push is refused and sends nothing (see
    /// [`PullError::WriterRacedItself`]). One key's writers must write one
    /// at a time; concurrent writers each need a key of their own.
    /// To recover, drop this head's write: pull the upstream into a
    /// replica that has not written, and write again there.
    #[error(
        "Branch {branch}'s head {}@{} has a rival on the upstream: another replica writing as \
         this one minted the same version over another tree (ours {:?}, theirs {:?}). One key \
         must not write concurrently from two replicas; give each writer its own key",
        .ours.edition, .ours.origin(), .ours.tree, .theirs.tree
    )]
    WriterRacedItself {
        /// The local branch whose push was refused.
        branch: String,
        /// This branch's head.
        ours: Box<Revision>,
        /// The upstream's head, of the same version over another tree.
        theirs: Box<Revision>,
    },

    /// The branch's upstreams could not be resolved.
    #[error(transparent)]
    Upstreams(#[from] ResolveUpstreamsError),

    /// The head references content no store the push can reach holds:
    /// not this replica's store, not the push target, not any other
    /// remote the branch synced with. A replica stores what it mints, so
    /// this is content it minted and then lost from its store (a disk
    /// that dropped a file, a store cleared in part). The push is refused
    /// before the head is published, so the target keeps its head, and no
    /// replica is handed a head it cannot read through.
    #[error(
        "Branch {branch}'s head references {missing}, which no store holds: not this \
         replica's store, not the push target, not any remote it synced with. Nothing \
         was published"
    )]
    Unheld {
        /// The local branch whose push was refused.
        branch: String,
        /// The first content found missing everywhere.
        missing: Unheld,
    },
}

/// Content a push needs on its target and found in no store
/// ([`PushError::Unheld`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Unheld {
    /// A tree node, by its hash.
    Node(Blake3Hash),
    /// A blob's bytes, by their hash.
    Blob(Blake3Hash),
    /// A value too large for its row, by its reference.
    SpilledValue(Blake3Hash),
}

impl fmt::Display for Unheld {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Unheld::Node(hash) => write!(f, "tree node {hash}"),
            Unheld::Blob(hash) => write!(f, "blob {hash}"),
            Unheld::SpilledValue(hash) => write!(f, "spilled value {hash}"),
        }
    }
}

/// Errors returned by cell resolve operations.
#[derive(Error, Debug)]
pub enum ResolveError {
    /// CAS edition mismatch — the backing store saw a different edition.
    #[error("Version mismatch: expected {expected:?}, found {current}")]
    VersionMismatch {
        /// The edition we held locally.
        expected: Option<Version>,
        /// What the cell holds instead, as far as the store could tell.
        current: Current,
    },

    /// Storage backend failure.
    #[error("Storage error: {0}")]
    Storage(String),

    /// The request was not authorized.
    #[error(transparent)]
    Authorization(#[from] AuthorizeError),

    /// The request was not carried out, for a reason that is not an
    /// access decision.
    #[error(transparent)]
    Rejected(#[from] Rejection),

    /// IO failure.
    #[error("IO error: {0}")]
    Io(#[from] io::Error),

    /// Failed to decode the resolved bytes.
    #[error("Decode error: {0}")]
    Decode(String),

    /// What this replica keeps of a cell does not decode: its file is empty
    /// after a power cut, for one. Nothing is read or written in its place, as
    /// that would lose what it named without a word. The other branches of
    /// the repository still open.
    #[error(
        "The cell {cell} kept here is damaged, or of a form this release does not know: {reason}"
    )]
    Damaged {
        /// The cell, by its space and name: `branch/main/revision` is the head
        /// of the branch `main`. A replica on a file system keeps it in the
        /// file of that path under the repository's `memory`.
        cell: String,
        /// Why it does not decode.
        reason: String,
    },

    /// The branch's head is at a format level past what this release
    /// reads: a newer release wrote it, and its tree is not read here.
    #[error(
        "This head needs format level {level}, and this release reads up to level {reads_up_to}; upgrade dialog to read it"
    )]
    NewerFormat {
        /// The head's format level.
        level: u64,
        /// The highest level this release reads.
        reads_up_to: u64,
    },

    /// The branch's head carries a critical format field this release
    /// does not know.
    #[error(
        "This head carries the critical format field {code:#x}, which this release does not know; upgrade dialog to read it"
    )]
    UnknownField {
        /// The field's code.
        code: u64,
    },

    /// The branch's head carries format fields that do not read.
    #[error("Malformed head: {0}")]
    MalformedHead(String),
}

impl AuthorizationFailure for ResolveError {
    fn authorization_failure(&self) -> Option<&AuthorizeError> {
        match self {
            Self::Authorization(reason) => Some(reason),
            _ => None,
        }
    }
}

impl From<MemoryError> for ResolveError {
    fn from(error: MemoryError) -> Self {
        match error {
            MemoryError::VersionMismatch { expected, current } => {
                Self::VersionMismatch { expected, current }
            }
            MemoryError::Storage(message) => Self::Storage(message),
            MemoryError::Rejected(error) => Self::Rejected(error),
            MemoryError::Authorization(error) => Self::Authorization(error),
        }
    }
}

/// Errors returned by cell publish operations.
#[derive(Error, Debug)]
pub enum PublishError {
    /// CAS edition mismatch — another writer won the race.
    #[error("Version mismatch: expected {expected:?}, found {current}")]
    VersionMismatch {
        /// The edition we held locally.
        expected: Option<Version>,
        /// What the cell holds instead, as far as the store could tell
        /// (see [`MemoryError::VersionMismatch`]).
        current: Current,
    },

    /// Storage backend failure.
    #[error("Storage error: {0}")]
    Storage(String),

    /// The request was not authorized.
    #[error(transparent)]
    Authorization(#[from] AuthorizeError),

    /// The request was not carried out, for a reason that is not an
    /// access decision.
    #[error(transparent)]
    Rejected(#[from] Rejection),

    /// IO failure.
    #[error("IO error: {0}")]
    Io(#[from] io::Error),

    /// Failed to encode the value before publishing.
    #[error("Encode error: {0}")]
    Encode(String),
}

impl AuthorizationFailure for PublishError {
    fn authorization_failure(&self) -> Option<&AuthorizeError> {
        match self {
            Self::Authorization(reason) => Some(reason),
            _ => None,
        }
    }
}

/// Errors returned by cell retract operations.
#[derive(Error, Debug)]
pub enum RetractError {
    /// Nothing was observed to retract.
    ///
    /// Retraction names the version it expects to remove, so a caller
    /// that has not resolved the cell has nothing to name. Resolve it
    /// first, or retract through
    /// [`expecting`](crate::Retract::expecting) with a version held
    /// from elsewhere.
    #[error("Cannot retract a cell whose version has not been observed")]
    Unobserved,

    /// CAS edition mismatch -- the cell moved under us.
    #[error("Version mismatch: expected {expected:?}, found {current}")]
    VersionMismatch {
        /// The edition we expected to remove.
        expected: Option<Version>,
        /// What the cell holds instead, as far as the store could tell
        /// (see [`MemoryError::VersionMismatch`]).
        current: Current,
    },

    /// Storage backend failure.
    #[error("Storage error: {0}")]
    Storage(String),

    /// The request was not authorized.
    #[error(transparent)]
    Authorization(#[from] AuthorizeError),

    /// The request was not carried out, for a reason that is not an
    /// access decision.
    #[error(transparent)]
    Rejected(#[from] Rejection),
}

impl AuthorizationFailure for RetractError {
    fn authorization_failure(&self) -> Option<&AuthorizeError> {
        match self {
            Self::Authorization(reason) => Some(reason),
            _ => None,
        }
    }
}

impl From<MemoryError> for RetractError {
    fn from(error: MemoryError) -> Self {
        match error {
            MemoryError::VersionMismatch { expected, current } => {
                Self::VersionMismatch { expected, current }
            }
            MemoryError::Storage(message) => Self::Storage(message),
            MemoryError::Rejected(error) => Self::Rejected(error),
            MemoryError::Authorization(error) => Self::Authorization(error),
        }
    }
}

impl From<MemoryError> for PublishError {
    fn from(error: MemoryError) -> Self {
        match error {
            MemoryError::VersionMismatch { expected, current } => {
                Self::VersionMismatch { expected, current }
            }
            MemoryError::Storage(message) => Self::Storage(message),
            MemoryError::Rejected(error) => Self::Rejected(error),
            MemoryError::Authorization(error) => Self::Authorization(error),
        }
    }
}

/// Errors returned by the remote archive upload command.
#[derive(Error, Debug)]
pub enum UploadError {
    /// Failed to walk the local tree to enumerate novel nodes.
    #[error("Failed to enumerate novel tree nodes: {0}")]
    Tree(#[from] DialogSearchTreeError),

    /// Failed to read a block from the local archive before uploading.
    #[error("Failed to read block from local archive: {0}")]
    LocalRead(#[source] ArchiveError),

    /// Failed to write a block to the remote archive.
    #[error("Failed to write block to remote archive: {0}")]
    RemoteWrite(#[source] ArchiveError),
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unused_async)]

    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use dialog_capability::access::AuthorizeError;

    use super::*;

    /// Only a block a remote did not serve is one to fetch later: bytes that
    /// do not verify, a storage that fails here and an access refused are not.
    #[dialog_common::test]
    fn it_tells_a_block_not_fetched_from_other_failures() {
        let silent = || Rejection::unavailable("no network");
        let through = |error: ArchiveError| DialogSearchTreeError::Storage(error.into());
        let fetched = through(ArchiveError::Rejected(silent()));
        assert!(CommitError::Tree(fetched).unfetched());
        let fetched = through(ArchiveError::Rejected(silent()));
        assert!(CommitError::probing("committed", fetched).unfetched());

        for other in [
            DialogStorageError::Storage("the disk".into()),
            DialogStorageError::Verification("other bytes".into()),
            DialogStorageError::Rejected(Rejection::Unclassified {
                detail: "no".into(),
            }),
        ] {
            let error = CommitError::probing("committed", DialogSearchTreeError::Storage(other));
            assert!(!error.unfetched(), "{error}");
        }
    }

    fn revoked() -> AuthorizeError {
        AuthorizeError::Revoked {
            subject: dialog_capability::did!(
                "did:key:z6MkrCD1csqtgdj8sRHYRPGLYcMFXAoDhkgvHNq2FML2xqCX"
            ),
            certificate: None,
            revocation: None,
        }
    }

    /// Confirm the reason is still reachable as a value, not as text.
    ///
    /// `#[error(transparent)]` delegates `source()` straight past the
    /// variant, so the wrapper chain does not expose the
    /// [`AuthorizeError`] as a source -- it is reachable by matching, and
    /// that is the property worth pinning: previously each hop rendered
    /// the reason with `to_string()`, so the only way to recover it was
    /// to parse the message.
    fn assert_revoked(rendered: &str) {
        assert!(
            rendered.contains("revoked"),
            "the reason survives the wrappers, got {rendered}"
        );
    }

    #[dialog_common::test]
    async fn it_preserves_memory_reasons_through_pull_and_push() {
        let pull = PullError::FetchRemoteBranch(FetchRemoteBranchError::Resolve(
            ResolveError::from(MemoryError::Authorization(revoked())),
        ));
        let push = PushError::PublishRemoteBranch(PublishRemoteBranchError::Publish(
            PublishError::from(MemoryError::Authorization(revoked())),
        ));

        // Structural: the reason is a value at the end of the chain.
        let PullError::FetchRemoteBranch(FetchRemoteBranchError::Resolve(
            ResolveError::Authorization(reason),
        )) = &pull
        else {
            panic!("expected an authorization reason, got {pull:?}");
        };
        assert!(matches!(reason, AuthorizeError::Revoked { .. }));

        assert_revoked(&pull.to_string());
        assert_revoked(&push.to_string());
    }

    #[dialog_common::test]
    async fn it_preserves_archive_reasons_through_pull_and_push() {
        let storage = DialogStorageError::from(ArchiveError::Authorization(revoked()));
        let pull = PullError::Tree(DialogSearchTreeError::from(storage));
        let push = PushError::Upload(UploadError::RemoteWrite(ArchiveError::Authorization(
            revoked(),
        )));

        assert_revoked(&pull.to_string());
        assert_revoked(&push.to_string());
    }

    #[dialog_common::test]
    async fn it_preserves_blob_reasons_through_push() {
        let push = PushError::Blob(BlobError::Authorization(revoked()));
        let PushError::Blob(BlobError::Authorization(reason)) = &push else {
            panic!("expected an authorization reason, got {push:?}");
        };
        assert!(matches!(reason, AuthorizeError::Revoked { .. }));
        assert_revoked(&push.to_string());
    }

    #[dialog_common::test]
    async fn it_preserves_fact_reasons_through_push() {
        let tree = DialogSearchTreeError::from(DialogStorageError::Authorization(revoked()));
        let push = PushError::Fact(DialogCorpusError::from(tree));
        let PushError::Fact(DialogCorpusError::Authorization(reason)) = &push else {
            panic!("the conversion flattened the reason: {push:?}");
        };
        assert!(matches!(reason, AuthorizeError::Revoked { .. }));
        assert_revoked(&push.to_string());
    }
}

/// Errors from materializing a branch's content locally
/// ([`Branch::download`](crate::Branch::download)).
#[derive(Error, Debug)]
pub enum DownloadError {
    /// An upstream's peer could not be resolved, so it cannot be reached.
    #[error("Upstream {upstream} is unreachable: {reason}")]
    Unreachable {
        /// The upstream branch entity.
        upstream: String,
        /// Why its peer could not be resolved.
        reason: String,
    },

    /// The materializing walk failed.
    #[error("Download walk failed: {0}")]
    Snapshot(#[from] SnapshotError),

    /// A node the replica holds a leaf under could not be read: the walk
    /// of a [`Download::QueriedRanges`](crate::Download::QueriedRanges)
    /// download.
    #[error("Download could not follow the tree: {0}")]
    Tree(DialogSearchTreeError),

    /// The revision to download is one this release does not read, or what
    /// the branch keeps for itself did not resolve.
    #[error(transparent)]
    Resolve(#[from] ResolveError),

    /// What was found held nowhere could not be recorded.
    #[error("Failed to record what is held nowhere: {0}")]
    Publish(#[from] PublishError),
}

/// Errors from snapshot export and import.
///
/// The digest-mismatch variants are the point of this type. A snapshot may
/// cross a trust boundary -- a source that fetched from a remote, or bytes
/// read from a file -- so content that does not hash to the address it
/// claims must be refused rather than stored. Both carry what was expected
/// and what arrived, so a caller can say which content was corrupt.
#[derive(Error, Debug)]
pub enum SnapshotError {
    /// A block's content did not hash to the digest it declared.
    ///
    /// Storing it anyway would not fail loudly: content-addressed bytes
    /// simply land at a different address, unreferenced, and surface much
    /// later as a missing node far from the cause.
    #[error("Block content does not match its address: expected {expected}, got {actual}")]
    BlockDigestMismatch {
        /// The address the block declared.
        expected: Blake3Hash,
        /// The address its content actually hashes to.
        actual: Blake3Hash,
    },

    /// A blob's content did not hash to the digest it declared.
    ///
    /// Detected at `finish`, once the last chunk has been written: a blob
    /// arrives in pieces, so it cannot be checked on arrival the way a
    /// block can.
    #[error("Blob content does not match its address: expected {expected}, got {actual}")]
    BlobDigestMismatch {
        /// The address the blob declared.
        expected: Blake3Hash,
        /// The address its content actually hashes to.
        actual: Blake3Hash,
    },

    /// The revision references a block this store does not hold.
    ///
    /// Only raised when the export was asked for a complete snapshot; a
    /// sparse one records the gap and carries on.
    #[error("Revision references block {digest}, which is not present")]
    MissingBlock {
        /// The address that could not be read.
        digest: Blake3Hash,
    },

    /// A spilled-value key carried a malformed content reference.
    #[error("Spilled-value reference is not 32 bytes: {0:?}")]
    InvalidSpillReference(Vec<u8>),

    /// The revision references a blob this store does not hold.
    #[error("Revision references blob {digest}, which is not present")]
    MissingBlob {
        /// The address that could not be read.
        digest: Blake3Hash,
    },

    /// Reading or writing an archive block failed.
    #[error(transparent)]
    Archive(#[from] ArchiveError),

    /// Reading or writing a blob failed.
    #[error(transparent)]
    Blob(#[from] BlobError),

    /// Walking the revision's tree failed.
    #[error(transparent)]
    Tree(#[from] DialogSearchTreeError),

    /// Reading a referenced fact failed.
    #[error(transparent)]
    Fact(#[from] DialogCorpusError),

    /// Accessing the archive backend failed.
    #[error(transparent)]
    Storage(#[from] DialogStorageError),
}

impl CommitError {
    /// `error`, met by the probe `what` that finds the rules a commit fires.
    /// A block no remote served stays told apart ([`unfetched`](Self::unfetched)),
    /// and so does a layer that does not read.
    ///
    /// Out of line: written into the read of a probe, it is paid for by each
    /// commit that meets no error.
    #[cold]
    #[inline(never)]
    pub(crate) fn probing(what: &str, error: impl Into<DialogCorpusError>) -> Self {
        match error.into() {
            error @ (DialogCorpusError::Rejected(_) | DialogCorpusError::UnreadLayer { .. }) => {
                Self::Fact(error)
            }
            error => Self::Induction(format!("{what} probe: {error}")),
        }
    }

    /// Whether the commit failed because it reads a block this replica does
    /// not hold and the remote it would come from did not answer, as where
    /// there is no network. Nothing was written, and the same commit may
    /// succeed once the remote answers.
    pub fn unfetched(&self) -> bool {
        let rejection = match self {
            Self::Fact(DialogCorpusError::Rejected(rejection)) => Some(rejection),
            Self::Tree(error) => error.rejection(),
            _ => None,
        };
        rejection.is_some_and(Rejection::is_transient)
    }
}

impl From<IdentityError> for CommitError {
    fn from(error: IdentityError) -> Self {
        Self::Fact(error.into())
    }
}

impl PullError {
    /// Whether the pull was refused because it has to settle what was written
    /// with the remote away, and the remote still does not answer. Nothing was
    /// moved, and the same pull may succeed once it does.
    pub fn unfetched(&self) -> bool {
        let Self::Unsettled { reason, .. } = self else {
            return false;
        };
        matches!(reason, DialogCorpusError::Rejected(why) if why.is_transient())
    }
}

/// `facts` as an error says them: the entity, the relation and the value.
fn said(facts: &[Fact]) -> String {
    let facts = facts.iter().map(|fact| match &fact.is {
        Value::Entity(is) => format!("({} {} {is})", fact.of, fact.the),
        Value::String(is) => format!("({} {} {is:?})", fact.of, fact.the),
        Value::Boolean(is) => format!("({} {} {is})", fact.of, fact.the),
        Value::UnsignedInt(is) => format!("({} {} {is})", fact.of, fact.the),
        Value::SignedInt(is) => format!("({} {} {is})", fact.of, fact.the),
        Value::Float(is) => format!("({} {} {is})", fact.of, fact.the),
        is => format!("({} {} {is:?})", fact.of, fact.the),
    });
    facts.collect::<Vec<_>>().join(" and ")
}
