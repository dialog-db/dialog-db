//! What a branch pulls from and pushes to.
//!
//! Which branches those are is recorded as `dialog.branch/pull` and
//! `dialog.branch/push` facts in the registry, and resolved into
//! [`Upstream`]s when the branch is opened. The one thing kept per
//! branch is how far it has synced with each: the tree it was last in
//! sync at, the base the next merge with that upstream runs from, in the
//! branch's `sync` cell.

use super::held_nowhere::SetAside;
use crate::RemoteFallback;
use crate::{
    Branch, ConnectedBranch, ConnectedReplica, PublishError, ResolveError, Revision, SiteAddress,
    TreeReference,
};
use dialog_capability::{Did, Provider, Subject};
use dialog_common::{ConditionalSend, ConditionalSync};
use dialog_corpus::Entity;
use dialog_corpus::history::{Context, Origin, RevisionRecord, Version, Watermark};
use dialog_effects::memory::{Publish, Resolve, Version as Edition};
use serde::{Deserialize, Serialize};
use std::fmt::{self, Display, Formatter};

use super::twin::{Doubts, Verdict};

pub(crate) mod legacy;

/// Which branch an upstream is, as the sync record keys it: a branch on
/// this replica by name, a branch at a peer by entity.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Target {
    /// A branch on this replica.
    Local(String),
    /// A branch on a peer's replica.
    Remote(Entity),
}

/// The branch's name, or the entity of a branch at a peer.
impl Display for Target {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::Local(name) => f.write_str(name),
            Self::Remote(entity) => write!(f, "{entity}"),
        }
    }
}

/// An upstream a branch pulls from or pushes to, with the tree the branch
/// was last in sync with it at.
#[derive(Debug, Clone)]
pub enum Upstream {
    /// A branch on this replica.
    Local {
        /// The branch name.
        branch: String,
        /// The tree at the last sync, if any sync has happened.
        tree: Option<TreeReference>,
    },
    /// A branch of a repository held at a peer.
    Remote {
        /// The repository, at the peer.
        remote: ConnectedReplica,
        /// The branch name there.
        branch: String,
        /// The tree at the last sync, if any sync has happened.
        tree: Option<TreeReference>,
    },
    /// A branch whose peer could not be resolved when the branch was
    /// opened. Syncing with it fails, saying why; reading around it does
    /// not.
    Unreachable {
        /// The branch entity.
        target: Entity,
        /// Why it could not be resolved.
        reason: String,
        /// The tree at the last sync, if any sync has happened.
        tree: Option<TreeReference>,
    },
}

/// Reads a stored sync base.
///
/// "Never synced" is written as an absent tree. Versions before the
/// sentinel-free empty tree recorded it as the all-zero tree reference
/// instead; no real tree has that root (the empty tree persists as a
/// manifest-carrying node), so zero reads back as `None` too.
pub(crate) mod sync_base {
    use crate::TreeReference;
    use serde::{Deserialize, Deserializer};

    const NEVER_SYNCED: [u8; 32] = [0u8; 32];

    pub(crate) fn deserialize<'de, D>(deserializer: D) -> Result<Option<TreeReference>, D::Error>
    where
        D: Deserializer<'de>,
    {
        let stored = Option::<TreeReference>::deserialize(deserializer)?;
        Ok(stored.filter(|tree| *tree.hash() != NEVER_SYNCED))
    }
}

impl Upstream {
    /// The tree at the last sync with this upstream, if any sync has
    /// happened: `None` means the divergence point is "anything in the
    /// upstream from now on".
    pub fn tree(&self) -> Option<&TreeReference> {
        match self {
            Self::Local { tree, .. }
            | Self::Remote { tree, .. }
            | Self::Unreachable { tree, .. } => tree.as_ref(),
        }
    }

    /// This upstream, last in sync at `tree`, or never when `None`.
    pub fn with_tree(self, tree: impl Into<Option<TreeReference>>) -> Self {
        let tree = tree.into();
        match self {
            Self::Local { branch, .. } => Self::Local { branch, tree },
            Self::Remote { remote, branch, .. } => Self::Remote {
                remote,
                branch,
                tree,
            },
            Self::Unreachable { target, reason, .. } => Self::Unreachable {
                target,
                reason,
                tree,
            },
        }
    }

    /// Which branch this is, as the sync record keys it.
    pub fn target(&self) -> Target {
        match self {
            Self::Local { branch, .. } => Target::Local(branch.clone()),
            Self::Remote { remote, branch, .. } => {
                Target::Remote(remote.replica().branch(branch.as_str()).this)
            }
            Self::Unreachable { target, .. } => Target::Remote(target.clone()),
        }
    }

    /// Where this upstream lives, as a route to record.
    pub(crate) fn route(&self) -> Route {
        match self {
            Self::Local { branch, .. } => Route::Local {
                branch: branch.clone(),
            },
            Self::Remote { remote, branch, .. } => Route::Remote {
                peer: remote.peer().clone(),
                name: remote.label(),
                addresses: remote.addresses().to_vec(),
                subject: remote.did(),
                branch: branch.clone(),
            },
            Self::Unreachable { target, reason, .. } => Route::Unreachable {
                target: target.clone(),
                reason: reason.clone(),
            },
        }
    }

    /// Whether two upstreams are the same branch, whatever their sync
    /// state.
    pub fn same_target(&self, other: &Upstream) -> bool {
        self.target() == other.target()
    }

    /// Where a read this upstream holds by reference falls back to.
    pub(crate) fn fallback(&self) -> RemoteFallback {
        match self {
            Self::Local { .. } => RemoteFallback::None,
            Self::Remote { remote, .. } => RemoteFallback::Remote(remote.clone()),
            Self::Unreachable { target, reason, .. } => RemoteFallback::Unavailable {
                remote: target.to_string(),
                reason: reason.clone(),
            },
        }
    }
}

/// A set of upstreams.
#[derive(Debug, Clone, Default)]
pub struct Upstreams(Vec<Upstream>);

impl Upstreams {
    /// The entry for the same branch as `target`, if present.
    pub fn find(&self, target: &Upstream) -> Option<&Upstream> {
        self.0.iter().find(|entry| entry.same_target(target))
    }

    /// Iterate over the upstreams.
    pub fn iter(&self) -> impl Iterator<Item = &Upstream> {
        self.0.iter()
    }

    /// Whether there are none.
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Add `upstream` unless the same branch is already here.
    pub(crate) fn insert(&mut self, upstream: Upstream) {
        if self.find(&upstream).is_none() {
            self.0.push(upstream);
        }
    }
}

impl FromIterator<Upstream> for Upstreams {
    fn from_iter<I: IntoIterator<Item = Upstream>>(iter: I) -> Self {
        let mut upstreams = Self::default();
        for upstream in iter {
            upstreams.insert(upstream);
        }
        upstreams
    }
}

/// What a branch's `tracking` cell holds: its upstreams as last resolved
/// from the registry, and how far it has synced with each.
///
/// The routes are a cache of the registry's `dialog.branch/pull` and
/// `dialog.branch/push` facts, resolved to where each upstream lives. A
/// sync that finds the registry moved since they were resolved resolves
/// them again. Reads that fall back to an upstream use them as they
/// stand, so a branch opened cold still knows where the content it holds
/// by reference lives.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Tracking {
    /// The routes, and the registry revision they were resolved at;
    /// `None` until first resolved.
    pub resolved: Option<Resolved>,
    /// The tree each upstream was last in sync at.
    pub synced: Vec<Synced>,
}

/// A branch's routes, resolved from the registry at a revision.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Resolved {
    /// The registry revision they were resolved at.
    pub at: Option<Revision>,
    /// Where each branch pulled from lives.
    pub pulls: Vec<Route>,
    /// Where each branch pushed to lives.
    pub pushes: Vec<Route>,
}

/// Where an upstream lives, as resolved from the registry.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum Route {
    /// A branch on this replica.
    Local {
        /// The branch name.
        branch: String,
    },
    /// A branch of a repository held at a peer.
    Remote {
        /// The peer.
        peer: Entity,
        /// The peer's local name, if it has one.
        name: Option<String>,
        /// Where the peer is reached.
        addresses: Vec<SiteAddress>,
        /// The repository, at the peer.
        subject: Did,
        /// The branch name there.
        branch: String,
    },
    /// A branch whose peer could not be resolved.
    Unreachable {
        /// The branch entity.
        target: Entity,
        /// Why it could not be resolved.
        reason: String,
    },
}

impl Route {
    /// The upstream this route leads to, last in sync at `tree` (never,
    /// when `None`), with a remote's state cached under `host`.
    pub(crate) fn upstream(&self, host: &Subject, tree: Option<TreeReference>) -> Upstream {
        match self {
            Self::Local { branch } => Upstream::Local {
                branch: branch.clone(),
                tree,
            },
            Self::Remote {
                peer,
                name,
                addresses,
                subject,
                branch,
            } => Upstream::Remote {
                remote: ConnectedReplica::new(
                    host.clone(),
                    peer.clone(),
                    name.clone(),
                    addresses.clone(),
                    subject.clone(),
                ),
                branch: branch.clone(),
                tree,
            },
            Self::Unreachable { target, reason } => Upstream::Unreachable {
                target: target.clone(),
                reason: reason.clone(),
                tree,
            },
        }
    }
}

/// One upstream's sync state.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Synced {
    /// The upstream.
    pub target: Target,
    /// The tree at the last sync.
    pub tree: TreeReference,
    /// Where it lives, as it was reached. Kept so the branch knows where
    /// content it adopted came from even when it synced with a branch
    /// once, without tracking it: pushing that content on needs to know
    /// which peers can serve it.
    pub route: Route,
}

impl Tracking {
    /// The tree recorded for `target`, if it has been synced.
    pub fn get(&self, target: &Target) -> Option<&TreeReference> {
        self.synced
            .iter()
            .find(|synced| synced.target == *target)
            .map(|synced| &synced.tree)
    }

    /// The tree to merge with `target` from: the one recorded, or `None`
    /// before any sync, when everything the upstream holds is new.
    pub fn tree(&self, target: &Target) -> Option<TreeReference> {
        self.get(target).cloned()
    }

    /// Record that `upstream` was last in sync at its tree. An upstream
    /// never synced has nothing to record, and a record it had is
    /// forgotten.
    pub fn record(&mut self, upstream: &Upstream) {
        let target = upstream.target();
        let Some(tree) = upstream.tree().cloned() else {
            self.synced.retain(|synced| synced.target != target);
            return;
        };
        let route = upstream.route();
        match self
            .synced
            .iter_mut()
            .find(|synced| synced.target == target)
        {
            Some(synced) => {
                synced.tree = tree;
                synced.route = route;
            }
            None => self.synced.push(Synced {
                target,
                tree,
                route,
            }),
        }
    }

    /// Every branch this one has synced with, tracked or not: where the
    /// content it holds came from.
    pub(crate) fn synced_with(&self, host: &Subject) -> Upstreams {
        self.synced
            .iter()
            .map(|synced| synced.route.upstream(host, Some(synced.tree.clone())))
            .collect()
    }

    /// The first route at a peer, reachable or not, among the pulls and
    /// then the pushes: where reads held by reference fall back to.
    pub(crate) fn first_remote_route(&self) -> Option<&Route> {
        let resolved = self.resolved.as_ref()?;
        resolved
            .pulls
            .iter()
            .chain(resolved.pushes.iter())
            .find(|route| !matches!(route, Route::Local { .. }))
    }

    /// The upstreams pulled from, each with its sync state.
    pub(crate) fn pulls(&self, host: &Subject) -> Upstreams {
        self.upstreams_of(host, |resolved| &resolved.pulls)
    }

    /// The upstreams pushed to, each with its sync state.
    pub(crate) fn pushes(&self, host: &Subject) -> Upstreams {
        self.upstreams_of(host, |resolved| &resolved.pushes)
    }

    fn upstreams_of(&self, host: &Subject, routes: impl Fn(&Resolved) -> &Vec<Route>) -> Upstreams {
        let Some(resolved) = self.resolved.as_ref() else {
            return Upstreams::default();
        };
        routes(resolved)
            .iter()
            .map(|route| {
                let upstream = route.upstream(host, None);
                let tree = self.tree(&upstream.target());
                upstream.with_tree(tree)
            })
            .collect()
    }
}

/// The input shape for [`Branch::set_upstream`](super::Branch::set_upstream)
/// and the one-off targets of a pull or push.
///
/// Wraps a local branch or a branch at a peer. Convertible into an
/// [`Upstream`] never synced with, whose merge runs from the empty tree.
pub enum UpstreamBranch {
    /// A local branch. Both variants are boxed: the handles are large
    /// and this enum is a short-lived constructor argument.
    Local(Box<Branch>),
    /// A branch at a peer.
    Remote(Box<ConnectedBranch>),
}

impl From<&Branch> for UpstreamBranch {
    fn from(branch: &Branch) -> Self {
        UpstreamBranch::Local(Box::new(branch.clone()))
    }
}

impl From<Branch> for UpstreamBranch {
    fn from(branch: Branch) -> Self {
        UpstreamBranch::Local(Box::new(branch))
    }
}

impl From<&ConnectedBranch> for UpstreamBranch {
    fn from(branch: &ConnectedBranch) -> Self {
        UpstreamBranch::Remote(Box::new(branch.clone()))
    }
}

impl From<ConnectedBranch> for UpstreamBranch {
    fn from(branch: ConnectedBranch) -> Self {
        UpstreamBranch::Remote(Box::new(branch))
    }
}

impl From<UpstreamBranch> for Upstream {
    fn from(source: UpstreamBranch) -> Self {
        match source {
            UpstreamBranch::Local(branch) => Upstream::Local {
                branch: branch.name().to_string(),
                tree: None,
            },
            UpstreamBranch::Remote(branch) => Upstream::Remote {
                remote: branch.repository().clone(),
                branch: branch.name().to_string(),
                tree: None,
            },
        }
    }
}

/// The revision whose tree each sync base is, kept in a cell of its own
/// beside the tracking cell (`BranchReference::bases`).
///
/// A merge from a sync base takes everything the base holds as already in
/// both heads, which holds only while both heads hold the revision whose
/// tree the base is: a reset to an older head, or a head kept against a
/// rival merge, makes it untrue. So a sync records that revision with the
/// base, and a pull checks it. It is written after the tracking cell, and
/// an older release writes the tracking cell alone, so the two can
/// disagree. An entry counts only while its tree is the tracking cell's
/// tree for the same upstream; otherwise the revision is unknown, and an
/// unknown base is not merged from.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub(crate) struct Bases {
    bases: Vec<Base>,
    /// What not to believe of the contexts of sync bases (see `twin`): of one
    /// recorded, and of one a pull is about to move to. An older release
    /// leaves them out of what it writes.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    doubted: Vec<DoubtedBase>,
    /// The records of merges this branch dropped, for its next revisions to
    /// carry (see `dropped::Dropped`). An older release leaves them out of
    /// what it writes.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    dropped: Vec<RevisionRecord>,
    /// How far each writer is known to have written: a pull that merged held
    /// a record of that commit, signed by the writer, or the head it minted. It
    /// says nothing of what any head has seen, so it stays true when the branch
    /// is reset. An older release leaves it out of what it writes, and the next
    /// pull that merges asks for those records again.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    checked: Vec<(Origin, Watermark)>,
    /// What the head names and no remote of the branch holds (see
    /// `held_nowhere`). An older release leaves it out of what it writes.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    held_nowhere: Vec<SetAside>,
    /// The heads pulls set aside. An older release leaves them out of what
    /// it writes, and the next pull that meets one puts it back.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    aside: Vec<HeadSetAside>,
    /// The claims pulls set aside, kept as `aside` is.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    claims: Vec<ClaimSetAside>,
    /// The revision at which this device last wrote what an earlier release
    /// stored under the names this one gives: a head that has not seen it and
    /// awaits no migration was moved apart from this one. An older release
    /// leaves it out of what it writes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    moved: Option<Version>,
    /// The head this device had when it first merged one that was moved apart
    /// from it, until a migration has gone over what the merges brought. It is
    /// kept here and not said by the head, as a branch whose head awaits a
    /// migration can be neither written nor pushed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    apart: Option<Revision>,
}

/// What a head says it has seen of a writer who has not written that far, as
/// far as anything shows, or whose commits it does not hold as they were
/// signed. A pull goes on without it: else it would take what that writer
/// commits next for seen, and drop it.
///
/// The head is an upstream's, or this branch's own, which can have taken the
/// claim over with the head of a peer it followed. So its issuer is who signed
/// the head that says so, and not always who said it first.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClaimSetAside {
    /// The upstream that was pulled from.
    pub upstream: Target,
    /// The head that claims it.
    pub head: Version,
    /// Who signed that head.
    pub issuer: Did,
    /// The last commit of the writer that the head claims to have seen.
    pub claimed: Version,
    /// The last one it is believed to have seen, if any.
    pub believed: Option<Version>,
}

/// The head of an upstream that a pull could not use and set aside: it does
/// not decode, its signature does not hold, or nothing tells what it has seen. The pull took nothing from it,
/// and a push replaces it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HeadSetAside {
    /// The upstream whose head it is.
    pub upstream: Target,
    /// The version of it, as the remote names it.
    pub version: Edition,
    /// What of it is damaged.
    pub damage: Damage,
    /// What is wrong with it.
    pub reason: String,
}

/// What of a head that was set aside is damaged, which decides whether a push
/// may replace it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Damage {
    /// The head itself, as it was read. A push reads it again: it may have
    /// been damaged on the way here only, or a later release may read it.
    Head,
    /// What the head says it has seen, which is in its tree, though the head
    /// itself is as its writer signed it. The tree was read by its hash, so
    /// reading it again says nothing new.
    Context,
}

/// One upstream's sync base, the revision whose tree it is, and the head
/// that held it when the sync recorded it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Base {
    target: Target,
    tree: TreeReference,
    version: Version,
    held: Version,
}

/// What not to believe of `target`'s sync base, where that is `tree`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct DoubtedBase {
    target: Target,
    tree: TreeReference,
    doubts: Doubts,
}

impl Bases {
    /// Where this device moved the branch from the release before.
    pub(crate) fn moved(&self) -> Option<&Version> {
        self.moved.as_ref()
    }

    /// Hold `at` as where this device moved the branch.
    pub(crate) fn move_at(&mut self, at: Version) {
        self.moved = Some(at);
    }

    /// The head before the first merge with one moved apart from it that no
    /// migration has gone over.
    pub(crate) fn apart(&self) -> Option<&Revision> {
        self.apart.as_ref()
    }

    /// Forget `before`, which a migration went over.
    pub(crate) fn settle_apart(&mut self, before: &Revision) {
        self.apart.take_if(|held| held == before);
    }

    /// How far each writer is known to have written.
    pub(super) fn checked(&self) -> Context {
        self.checked.iter().copied().collect()
    }

    /// The records of dropped merges.
    pub(crate) fn dropped(&self) -> &[RevisionRecord] {
        &self.dropped
    }

    /// Hold `records` as those of the dropped merges.
    pub(crate) fn keep_dropped(&mut self, records: Vec<RevisionRecord>) {
        self.dropped = records;
    }

    /// What the head names and no remote of the branch holds.
    pub(crate) fn held_nowhere(&self) -> &[SetAside] {
        &self.held_nowhere
    }

    /// Hold `list` as what is held nowhere.
    pub(crate) fn keep_held_nowhere(&mut self, list: Vec<SetAside>) {
        self.held_nowhere = list;
    }

    /// The heads set aside.
    pub(crate) fn aside(&self) -> &[HeadSetAside] {
        &self.aside
    }

    /// Hold `aside` as what was set aside of `upstream`, or that nothing is.
    fn set_aside(&mut self, upstream: &Target, aside: Option<HeadSetAside>) {
        self.aside.retain(|held| held.upstream != *upstream);
        self.aside.extend(aside);
    }

    /// The revision whose tree `tree` is, as last recorded for `target`,
    /// if the record is of that tree.
    pub(crate) fn version(&self, target: &Target, tree: &TreeReference) -> Option<Version> {
        self.bases
            .iter()
            .find(|base| base.target == *target && base.tree == *tree)
            .map(|base| base.version)
    }

    /// The head that held `target`'s sync base when the sync recorded it,
    /// if the record is of `tree` and of the revision `version`.
    ///
    /// Our head after a sync holds the base: it is the base's revision, or
    /// observes it, except for a head kept against a rival merge, or taken
    /// in place of ours (see [`replace`](Self::replace)), which holds the
    /// rival's data without its revision. Only a push uses this, to move
    /// such a head onto the rival's when the rival has not moved; a merge
    /// must not, since it would take the rival's own record as already in
    /// our head.
    pub(crate) fn held(
        &self,
        target: &Target,
        tree: &TreeReference,
        version: &Version,
    ) -> Option<Version> {
        self.bases
            .iter()
            .find(|base| base.target == *target && base.tree == *tree && base.version == *version)
            .map(|base| base.held)
    }

    /// What not to believe of what `target`'s sync base says it has seen,
    /// where that base is `tree`.
    pub(super) fn doubts(&self, target: &Target, tree: &TreeReference) -> Option<&Doubts> {
        self.doubted
            .iter()
            .find(|base| base.target == *target && base.tree == *tree)
            .map(|base| &base.doubts)
    }

    /// Record `doubts` of `target`'s sync base where that is `tree`, whether
    /// it is yet or not. What is recorded of another tree stays.
    fn doubt(&mut self, target: Target, tree: TreeReference, doubts: Doubts) {
        self.doubted
            .retain(|base| base.target != target || base.tree != tree);
        self.doubted.push(DoubtedBase {
            target,
            tree,
            doubts,
        });
    }

    /// Record that `target`'s sync base is `tree`, the tree of `version`,
    /// held by our head `held`, and what the pull of it found of the claims of
    /// the two heads. What was recorded of its other bases is forgotten.
    pub(super) fn record(
        &mut self,
        target: Target,
        tree: TreeReference,
        (version, verdict): (Version, Verdict),
        held: Version,
    ) {
        self.set_aside(&target, None);
        self.claims.retain(|claim| claim.upstream != target);
        self.claims.extend(verdict.claims);
        if let Some(checked) = verdict.checked {
            let mut known = self.checked();
            known.merge(&checked);
            self.checked = known.iter().map(|(origin, at)| (*origin, *at)).collect();
        }
        self.doubted.retain(|base| base.target != target);
        if let Some(doubts) = verdict.doubts {
            self.doubt(target.clone(), tree.clone(), doubts);
        }
        match self.bases.iter_mut().find(|base| base.target == target) {
            Some(base) => {
                base.tree = tree;
                base.version = version;
                base.held = held;
            }
            None => self.bases.push(Base {
                target,
                tree,
                version,
                held,
            }),
        }
    }

    /// Record that `head` holds every sync base that `dropped` held.
    ///
    /// For a merge of ours that a pull drops for its rival `head`: the two
    /// hold the same facts, and `head` does not observe `dropped`. An
    /// upstream we pushed `dropped` to still stands at it, and without this
    /// our next push there would be refused although the upstream holds
    /// nothing we lack.
    pub(crate) fn replace(&mut self, dropped: &Version, head: Version) {
        for base in &mut self.bases {
            if base.held == *dropped {
                base.held = head;
            }
        }
    }
}

impl Branch {
    /// The heads of this branch's upstreams that its last pulls set aside,
    /// since this release cannot use them: damaged or forged ones. A head
    /// leaves the list once a pull finds a sound one in its place, or a push
    /// replaces it.
    pub fn heads_set_aside(&self) -> Vec<HeadSetAside> {
        self.based().aside().to_vec()
    }

    /// What heads claim to have seen, and the last pulls that merged did not
    /// believe (see [`ClaimSetAside`]). A claim leaves the list once a pull of
    /// that upstream merges a head without it, or a push replaces the head.
    ///
    /// A pull that only follows an upstream does not check what its head
    /// claims. The next one that merges does.
    pub fn claims_set_aside(&self) -> Vec<ClaimSetAside> {
        self.based().claims
    }

    /// Record `aside` as what was set aside of `upstream`, or that nothing
    /// is. Writes nothing where that is what the record says.
    pub(crate) async fn record_aside<Env, E>(
        &self,
        upstream: &Target,
        aside: Option<HeadSetAside>,
        env: &Env,
    ) -> Result<(), E>
    where
        Env: Provider<Publish> + Provider<Resolve> + ConditionalSync + 'static,
        E: From<PublishError> + From<ResolveError>,
    {
        self.revise_bases(|bases| bases.set_aside(upstream, aside.clone()), env)
            .await
    }

    /// Record `doubts` of `target`'s sync base before `tree` becomes it, and
    /// before our head takes over what that says: were it written after, as
    /// [`record_base`](Self::record_base) is, a crash between the two would
    /// leave a base that is believed. One that does not become the base says
    /// nothing, and the next record of `target` forgets it.
    pub(super) async fn doubt_base<Env, E>(
        &self,
        target: &Target,
        tree: &TreeReference,
        doubts: &Doubts,
        env: &Env,
    ) -> Result<(), E>
    where
        Env: Provider<Publish> + Provider<Resolve> + ConditionalSync + 'static,
        E: From<PublishError> + From<ResolveError>,
    {
        let doubt = |bases: &mut Bases| {
            if bases.doubts(target, tree) != Some(doubts) {
                bases.doubt(target.clone(), tree.clone(), doubts.clone());
            }
        };
        self.revise_bases(doubt, env).await
    }

    /// Note that the branch, whose head was `before`, merges one that another
    /// device migrated apart from it. An earlier such note stays, as nothing
    /// has gone over what came since.
    pub(super) async fn note_apart<Env, E>(&self, before: &Revision, env: &Env) -> Result<(), E>
    where
        Env: Provider<Publish> + Provider<Resolve> + ConditionalSync + 'static,
        E: From<PublishError> + From<ResolveError>,
    {
        let note = |bases: &mut Bases| {
            bases.apart.get_or_insert_with(|| before.clone());
        };
        self.revise_bases(note, env).await
    }

    /// Apply `revise` to the bases cell, on what another write left in it
    /// where one came first. Writes nothing where it changes nothing.
    async fn revise_bases<Env, E>(
        &self,
        revise: impl Fn(&mut Bases) + ConditionalSend,
        env: &Env,
    ) -> Result<(), E>
    where
        Env: Provider<Publish> + Provider<Resolve> + ConditionalSync + 'static,
        E: From<PublishError> + From<ResolveError>,
    {
        loop {
            let marker = self.bases.checkpoint();
            let mut bases = self.based();
            revise(&mut bases);
            if bases == self.based() {
                return Ok(());
            }
            match marker.publish(bases, env).await {
                Ok(_) => return Ok(()),
                Err(PublishError::VersionMismatch { .. }) => {
                    self.bases.resolve().perform(env).await?;
                }
                Err(error) => return Err(error.into()),
            }
        }
    }

    /// Record that `target`'s sync base is `tree`, the tree of `version`,
    /// held by our head `held`, once the tracking cell records that tree, and
    /// what the pull of it found of the claims of the two heads.
    /// `held` also holds every base that `dropped` did, where a pull dropped
    /// that merge of ours for it (see [`Bases::replace`]).
    ///
    /// Written after the tracking cell and not atomically with it: a crash
    /// between the two, or an older release moving the tracking cell, leaves
    /// this record naming another tree, which reads as an unknown revision,
    /// and a pull then merges from no base once. A mismatch is folded in
    /// again, as the tracking write does, until it lands, unless a
    /// concurrent sync has since moved the tracking cell's tree for
    /// `target`: that sync records its own base.
    pub(super) async fn record_base<Env, E>(
        &self,
        target: Target,
        tree: TreeReference,
        (version, verdict): (Version, Verdict),
        held: Version,
        dropped: Option<&Version>,
        env: &Env,
    ) -> Result<(), E>
    where
        Env: Provider<Publish> + Provider<Resolve> + ConditionalSync + 'static,
        E: From<PublishError> + From<ResolveError>,
    {
        loop {
            if self.tracked().get(&target) != Some(&tree) {
                return Ok(());
            }
            let marker = self.bases.checkpoint();
            let mut bases = self.based();
            let base = (version, verdict.clone());
            bases.record(target.clone(), tree.clone(), base, held);
            if let Some(dropped) = dropped {
                bases.replace(dropped, held);
            }
            match marker.publish(bases, env).await {
                Ok(_) => return Ok(()),
                Err(PublishError::VersionMismatch { .. }) => {
                    self.bases.resolve().perform(env).await?;
                    self.tracking().resolve().perform(env).await?;
                }
                Err(error) => return Err(error.into()),
            }
        }
    }
}

#[cfg(test)]
mod tests {

    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use super::{Bases, Target, Tracking, Upstream, Verdict};
    use crate::TreeReference;
    use dialog_corpus::history::{Edition, Origin, Version};

    /// Reads fall back to the first route at a peer among the pulls and
    /// then the pushes, an unreachable one included; local routes and an
    /// unresolved record have none.
    #[dialog_common::test]
    fn it_finds_the_first_route_at_a_peer() -> anyhow::Result<()> {
        use super::{Resolved, Route};
        let local = |branch: &str| Route::Local {
            branch: branch.into(),
        };
        let unreachable = |reason: &str| -> anyhow::Result<Route> {
            Ok(Route::Unreachable {
                target: dialog_corpus::Entity::new()?,
                reason: reason.into(),
            })
        };
        let tracking = |pulls, pushes| Tracking {
            resolved: Some(Resolved {
                at: None,
                pulls,
                pushes,
            }),
            synced: vec![],
        };

        assert_eq!(Tracking::default().first_remote_route(), None);
        assert_eq!(
            tracking(vec![local("main")], vec![local("develop")]).first_remote_route(),
            None
        );
        let pushed = unreachable("pushed")?;
        assert_eq!(
            tracking(vec![local("main")], vec![pushed.clone()]).first_remote_route(),
            Some(&pushed)
        );
        let pulled = unreachable("pulled")?;
        assert_eq!(
            tracking(vec![local("main"), pulled.clone()], vec![pushed]).first_remote_route(),
            Some(&pulled)
        );
        Ok(())
    }

    /// The sync record keeps one tree per upstream, replacing it in
    /// place, and answers no tree for an upstream never synced.
    #[dialog_common::test]
    fn it_records_one_tree_per_upstream() {
        let develop = |tree| Upstream::Local {
            branch: "develop".into(),
            tree: Some(TreeReference::from(tree)),
        };
        let main = |tree| Upstream::Local {
            branch: "main".into(),
            tree: Some(TreeReference::from(tree)),
        };
        let mut syncs = Tracking::default();

        assert_eq!(syncs.tree(&main([0; 32]).target()), None);
        syncs.record(&main([1; 32]));
        syncs.record(&develop([2; 32]));
        syncs.record(&main([3; 32]));

        assert_eq!(syncs.synced.len(), 2);
        assert_eq!(
            syncs.get(&main([0; 32]).target()),
            Some(&TreeReference::from([3; 32]))
        );
        assert_eq!(
            syncs.get(&develop([0; 32]).target()),
            Some(&TreeReference::from([2; 32]))
        );
    }

    /// A base's revision is known only for the tree it was recorded with:
    /// a tracking record that has moved on, as an older release or a
    /// crash between the two writes leaves it, finds none.
    #[dialog_common::test]
    fn it_knows_a_base_revision_only_for_its_own_tree() {
        let main = Target::Local("main".into());
        let develop = Target::Local("develop".into());
        let one = Version::new(Origin::from([7; 32]), Edition::GENESIS);
        let two = Version::new(Origin::from([8; 32]), Edition::GENESIS);
        let mut bases = Bases::default();
        bases.record(
            main.clone(),
            TreeReference::from([1; 32]),
            (one, Verdict::default()),
            one,
        );
        assert_eq!(
            bases.version(&main, &TreeReference::from([1; 32])),
            Some(one)
        );
        assert_eq!(bases.version(&main, &TreeReference::from([2; 32])), None);
        assert_eq!(bases.version(&develop, &TreeReference::from([1; 32])), None);
        bases.record(
            main.clone(),
            TreeReference::from([2; 32]),
            (two, Verdict::default()),
            one,
        );
        assert_eq!(bases.version(&main, &TreeReference::from([1; 32])), None);
        assert_eq!(
            bases.version(&main, &TreeReference::from([2; 32])),
            Some(two)
        );
        assert_eq!(
            bases.held(&main, &TreeReference::from([2; 32]), &two),
            Some(one),
            "the head that held it"
        );
        assert_eq!(
            bases.held(&main, &TreeReference::from([2; 32]), &one),
            None,
            "only for the revision recorded"
        );
    }
}
