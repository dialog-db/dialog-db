use super::archive::routes::Tracked;
use super::memory::Cell;
use crate::rules::SharedRuleCache;
use crate::rules::error::{Hydrated, RuleError};
use crate::{CacheBudget, Ephemeral, RemoteFallback, ResolveError, Revision};
use dialog_capability::Provider;
use dialog_common::Blake3Hash as NodeHash;
use dialog_common::{ConditionalSync, Holds};
use dialog_corpus::tree::CorpusNode;
use dialog_effects::archive::Load as ArchiveLoad;
use dialog_effects::blob::Load as BlobLoad;
use dialog_effects::memory;
use dialog_query::concept::query::PlanCache;
use dialog_search_tree::nodes;

use crate::repository::source::{Caches, Live};
use dialog_capability::{Capability, Did, Subject};
use dialog_corpus::Changes;
use dialog_corpus::DialogCorpusError;
use dialog_corpus::Entity;
use dialog_corpus::Value;
use dialog_corpus::history::{
    CausalityCache, ContextCache, RecordCache, RevisionRecord, TreeHistory, Version,
};
use dialog_corpus::history::{HistoryError, Origin};
use dialog_corpus::tree::{CorpusCache, SpillCache};
use dialog_corpus::{Exporter, Importer};
use dialog_effects::authority::{Operator, OperatorExt as _};
use dialog_query::DeductiveRule;
use dialog_query::query::Application;
use futures_util::lock::{Mutex as AsyncMutex, MutexGuard as AsyncMutexGuard};
use std::collections::HashMap;
use std::sync::atomic::AtomicUsize;
use std::sync::{Arc, Mutex, Weak};

mod asset;
pub(crate) mod induction;
pub use asset::*;

pub(crate) mod attributes;
pub use attributes::{BranchAttributes, Declared, Revoked, SetAsideDeclaration};

mod blob;
pub use blob::*;

mod claims;
pub use claims::*;

mod commit;
#[cfg(test)]
pub(crate) use commit::legacy;
pub use commit::*;

pub(crate) mod context;

mod delegation;
pub use delegation::*;

mod download;
pub use download::*;

/// The merges a branch dropped, and their records.
pub(crate) mod dropped;

mod export;
pub use export::*;

mod fetch;
pub use fetch::*;

mod held_nowhere;
pub use held_nowhere::*;

mod import;
pub use import::*;

mod load;
pub use load::*;

mod metadata;

pub mod registry;
pub use registry::{OpenRegistry, RegistryReference};

pub(crate) mod resolve;
pub use resolve::ResolveEnv;

mod open;
pub use open::*;

mod merge;
mod migrate;
pub(crate) mod missing;
pub use migrate::*;
mod pull;
pub use pull::*;

mod push;
pub use push::*;

mod reference;
pub use reference::*;

mod replicate;
pub use replicate::*;

mod reset;
pub use reset::*;

pub(crate) mod upgrade;
pub use upgrade::*;

mod select;
pub use select::*;

pub(crate) mod session;
use dialog_effects::archive::prelude::ArchiveScope;
pub use session::*;

mod subscription;
pub use subscription::*;

mod set_upstream;

pub(crate) mod shown;
pub use set_upstream::*;
use shown::Shown;

pub(crate) mod transaction;

pub(crate) mod repair;
pub(crate) mod twin;
pub use transaction::*;

pub(crate) mod upstream;
pub use upstream::*;

// Either feature: `integration-tests` runs these natively, and
// `web-integration-tests` runs the same tests as wasm subprocesses. The
// `dialog_common::test` macro emits a variant per mode, so gating the
// module on the native feature alone compiled it out of the cross-target
// run before the macro was ever reached.
#[cfg(all(
    test,
    any(feature = "integration-tests", feature = "web-integration-tests")
))]
mod integration_tests;

#[cfg(test)]
mod absent_field_tests;
#[cfg(test)]
mod asked_cycle_tests;
#[cfg(test)]
mod attributes_tests;
#[cfg(test)]
mod cause_match_tests;
#[cfg(test)]
mod cold_computed_join_tests;
#[cfg(test)]
mod cold_derived_join_tests;
#[cfg(test)]
mod cold_format_tests;
#[cfg(test)]
mod cold_join_tests;
#[cfg(test)]
mod cold_listing_tests;
#[cfg(test)]
mod cold_lookup_tests;
#[cfg(test)]
mod cold_merge_tests;
#[cfg(test)]
mod cold_number_join_tests;
#[cfg(test)]
mod cold_report_tests;
#[cfg(test)]
mod cold_retract_tests;
#[cfg(test)]
mod cold_scan_tests;
#[cfg(test)]
mod cold_unless_fact_tests;
#[cfg(test)]
mod cold_unless_tests;
#[cfg(test)]
mod cold_window_tests;
#[cfg(test)]
mod concept_layer_tests;
#[cfg(test)]
mod concept_number_tests;
#[cfg(test)]
mod cycle_growth_tests;
#[cfg(test)]
mod cycle_pick_tests;
#[cfg(test)]
mod cycle_type_tests;
#[cfg(test)]
mod cycle_way_tests;
#[cfg(test)]
mod damaged_tests;
#[cfg(test)]
mod derived_optional_tests;
#[cfg(test)]
mod derived_standing_tests;
#[cfg(test)]
mod derives_lookup_tests;
#[cfg(test)]
mod dictionary_election_tests;
#[cfg(test)]
mod dormancy_tests;
#[cfg(test)]
mod effect_label_tests;
#[cfg(test)]
mod elected_number_tests;
#[cfg(test)]
mod endless_rule_tests;
#[cfg(test)]
mod entity_column_tests;
#[cfg(test)]
mod entry_rewrite_tests;
#[cfg(test)]
mod equality_sides_tests;
#[cfg(test)]
mod first_entry_rule_tests;
#[cfg(test)]
mod first_fact_tests;
#[cfg(test)]
mod first_pull_tests;
#[cfg(test)]
mod format_tests;
#[cfg(test)]
mod handles_tests;
#[cfg(test)]
mod head_type_tests;
#[cfg(test)]
mod held_nowhere_tests;
#[cfg(test)]
mod import_tests;
#[cfg(test)]
mod isolation_tests;
#[cfg(test)]
mod kept_plan_tests;
#[cfg(test)]
mod keyed_probe_tests;
#[cfg(test)]
mod keyed_read_tests;
#[cfg(test)]
mod keys_tests;
#[cfg(test)]
mod laid_conclusion_tests;
#[cfg(test)]
mod laid_refusal_tests;
#[cfg(test)]
mod last_across_layers_tests;
#[cfg(test)]
mod layer_rules_tests;
#[cfg(test)]
mod list_rule_tests;
#[cfg(test)]
mod listed_cases_tests;
#[cfg(test)]
mod live_recursion_tests;
#[cfg(test)]
mod log_tests;
#[cfg(test)]
mod long_recursion_tests;
#[cfg(test)]
mod long_rule_tests;
#[cfg(test)]
mod lookup_by_value_tests;
#[cfg(test)]
mod malformed_tests;
#[cfg(test)]
mod many_negated_tests;
#[cfg(test)]
mod many_touched_tests;
#[cfg(all(test, not(target_arch = "wasm32")))]
mod migrate_once_tests;
#[cfg(test)]
mod missed_cycle_race_tests;
#[cfg(test)]
mod missed_cycle_tests;
#[cfg(test)]
mod named_layer_tests;
#[cfg(test)]
pub(crate) mod nested_value_tests;
#[cfg(test)]
mod never_holds_tests;
#[cfg(test)]
mod one_relation_twice_tests;
#[cfg(test)]
mod optional_field_tests;
#[cfg(test)]
mod optional_layer_tests;
#[cfg(test)]
mod other_attribute_tests;
#[cfg(test)]
mod outgrown_value_tests;
#[cfg(test)]
mod overlay_standing_tests;
#[cfg(test)]
mod own_field_tests;
#[cfg(test)]
mod paging_tests;
#[cfg(test)]
mod pattern_rule_tests;
#[cfg(test)]
mod place_limit_tests;
#[cfg(test)]
mod premise_maintenance_tests;
#[cfg(all(
    test,
    any(feature = "integration-tests", feature = "web-integration-tests")
))]
mod read_amplification;
#[cfg(test)]
mod read_deduced_tests;
#[cfg(test)]
mod recursion_round_tests;
#[cfg(test)]
mod registry_level_tests;
#[cfg(test)]
mod repeated_term_tests;
#[cfg(test)]
mod report_tests;
#[cfg(test)]
mod reserved_names_tests;
#[cfg(test)]
mod retract_cell_tests;
#[cfg(test)]
mod reused_read_tests;
#[cfg(test)]
mod review_port_a_2_tests;
#[cfg(test)]
mod review_port_a_3_tests;
#[cfg(test)]
mod review_port_a_4_tests;
#[cfg(test)]
mod review_port_a_5_tests;
#[cfg(test)]
mod review_port_a_6_tests;
#[cfg(test)]
mod review_port_a_7_tests;
#[cfg(test)]
mod review_port_a_tests;
#[cfg(test)]
pub(crate) mod rewritten_fact_tests;
#[cfg(test)]
mod rival_write_tests;
#[cfg(test)]
mod rule_arrival_tests;
#[cfg(test)]
mod rule_cause_layer_tests;
#[cfg(test)]
mod rule_dispatch_tests;
#[cfg(test)]
mod rule_field_identity_tests;
#[cfg(test)]
mod rule_fold_tests;
#[cfg(test)]
mod rule_layer_tests;
#[cfg(test)]
mod rule_report_tests;
#[cfg(test)]
mod rule_type_name_tests;
#[cfg(test)]
mod rule_writes_migration_tests;
#[cfg(test)]
mod rule_writes_tests;
#[cfg(test)]
mod second_body_tests;
#[cfg(test)]
mod segment_tests;
#[cfg(test)]
mod session_retraction_tests;
#[cfg(test)]
mod set_aside_tests;
#[cfg(test)]
mod several_written_tests;
#[cfg(test)]
mod source_map_tests;
#[cfg(test)]
mod storable_rule_tests;
#[cfg(test)]
mod stored_pick_tests;
#[cfg(test)]
mod stored_premise_order_tests;
#[cfg(test)]
mod stratum_succession_tests;
#[cfg(test)]
mod stray_entry_tests;
#[cfg(test)]
mod subscribe_deduced_tests;
#[cfg(test)]
mod subscribe_number_tests;
#[cfg(test)]
mod subscribe_rule_tests;
#[cfg(test)]
mod supplied_tests;
#[cfg(test)]
mod syntax_rule_tests;
#[cfg(test)]
mod tied_beyond_floats_tests;
#[cfg(test)]
mod twin_tests;
#[cfg(test)]
mod typed_read_tests;
#[cfg(test)]
mod typed_recursion_tests;
#[cfg(test)]
mod typed_rules_tests;
#[cfg(test)]
mod undecodable_tests;
#[cfg(test)]
mod unfit_value_tests;
#[cfg(test)]
mod unmet_bounds_tests;
#[cfg(test)]
mod unparsed_key_tests;
#[cfg(test)]
mod unread_record_tests;
#[cfg(test)]
mod unsaid;
#[cfg(test)]
mod untriggered_effect_tests;
#[cfg(test)]
mod upgrade_keyed_tests;
#[cfg(test)]
mod upgrade_unsettled_tests;
#[cfg(test)]
mod variable_relation_tests;
#[cfg(test)]
mod waiting_key_tests;
#[cfg(test)]
mod whole_cycle_tests;

/// Type alias for the search tree index.
pub type Index = dialog_corpus::Index;

/// A branch represents a named line of development within a repository.
///
/// Holds a [`BranchReference`] (scoped to `branch/{name}`) plus cells
/// for the branch's latest revision and optional upstream tracking.
#[derive(Debug, Clone)]
pub struct Branch {
    reference: BranchReference,
    revision: Cell<Revision>,
    /// What this branch pulls from and pushes to, as last resolved from
    /// the registry, and how far it has synced with each.
    tracking: Cell<Tracking>,
    /// The revision whose tree each sync base in `tracking` is, written
    /// after it (see `upstream::Bases`). Replica-local.
    bases: Cell<upstream::Bases>,
    /// The merges this branch dropped, whose records its next revisions
    /// carry.
    dropped: dropped::Dropped,
    /// The induction watermark: the last revision through which
    /// inductive rules evaluated on this replica. A transaction commit
    /// catches up over `(watermark, head]` before processing its own
    /// delta, so a head advance that bypassed induction — a pull, a
    /// raw [`Branch::commit`], a crash between publish and induce —
    /// is picked up at the next inducing instant. Replica-local;
    /// `None` (never induced) adopts the current head *without*
    /// retroactive firing.
    induction: Cell<Revision>,
    /// What the rules have yet to run over in the durable layers, though
    /// the watermark has moved past it. Replica-local.
    owed: induction::OwedCell,
    /// Node cache for tree reads: this repository's view of the one the
    /// environment holds (see [`HeldCaches`](crate::HeldCaches)), carried as
    /// a shared handle into every `Select`'s tree, so blocks read by one
    /// query stay warm for the next, and for the next open of the branch,
    /// instead of being re-fetched from storage. Content-addressed keys make
    /// sharing across revisions safe.
    node_cache: CorpusCache,
    /// Shared cache of spilled value blocks, keyed by their 32-byte content
    /// reference. Held by the environment for every repository and carried
    /// into every select so a repeated read of the same large (spilled) value
    /// skips the store fetch. Content-addressed, so it never serves stale bytes.
    spill_cache: SpillCache,
    /// How large the caches it was opened with may grow, and so the
    /// caches of a transaction batch staged from it.
    cache_limits: CacheBudget,
    /// Shared deductive-rule cache (discovery by head + hydrated bodies).
    /// Held by the environment for this branch and carried into every
    /// query's durable rule resolution, so the `dialog.rule/*` scan is paid
    /// once per (concept, head) rather than per query.
    rule_cache: SharedRuleCache,
    /// The branch's ephemeral line: session facts folded into every
    /// read of this branch, never committed. Shared across clones like
    /// the caches; every change mints an instant subscriptions
    /// maintain from. See [`Ephemeral`].
    overlay: Ephemeral,
    /// What makes a write show in the head and in the memory layers at
    /// once. See [`Shown`].
    shown: Shown,
    /// The tree a live query of this handle walked whole, from nothing. See
    /// [`Walked`](subscription::Walked).
    walked: subscription::Walked,
    /// Shared plan cache for the deductive rules resolved on this branch,
    /// keyed by content-addressed `(rule, adornment)`. Handed to each
    /// per-query `ConceptRules` assembly so a re-assembled rule set reuses
    /// plans an earlier query computed. Content-addressed keys make it
    /// safe across revisions, like `node_cache`.
    plan_cache: PlanCache,
    /// Shared memo of causal verdicts — claim causality and common
    /// ancestors — resolved against this branch's history. A verdict
    /// between fixed claims or revisions is immutable (append-only
    /// history can only extend the DAG above them), so entries never
    /// invalidate and one DAG walk serves every later query,
    /// transaction, or pull that asks the same question. See
    /// [`CausalityCache`].
    causality_cache: CausalityCache,
    /// Shared memo of causal contexts, keyed by head version. The
    /// context of a fixed head is immutable, like causal verdicts, so
    /// entries never invalidate. Pull reads the local head's context
    /// from here (falling back to the O(ancestry) walk once), and
    /// commit/pull insert the successor head's context derived
    /// incrementally — so steady-state sync never re-walks the DAG.
    /// See [`ContextCache`].
    context_cache: ContextCache,
    /// Shared memo of verified revision records, keyed by version. A
    /// version's record is immutable, so entries never invalidate; a
    /// hit spares the tree read, the decode, and the Ed25519
    /// verification that otherwise run on every ancestry step (skip
    /// extension, context walks, causality).
    record_cache: RecordCache,
    /// Shared memo of trees rewritten under the band this release writes
    /// (see `branch::migrate::aligned`), keyed by the root of the tree
    /// an earlier release laid out, holding the root of its rewrite. A
    /// rewrite is a pure function of the tree, so entries never
    /// invalidate; a hit spares the full rewrite a pull would otherwise
    /// repeat for a sync base it rewrote as the previous upstream head.
    rewrite_cache: dialog_search_tree::Cache<NodeHash, NodeHash>,
    /// Carries the live buffered spine between this branch's commits (keyed
    /// by the tree root it was persisted as, so any out-of-band head change
    /// safely misses), sparing every commit the root-frame decode and
    /// sealed-buffer bulk copies of a fresh open. Shared across clones like
    /// the caches.
    spine: dialog_corpus::SpineSlot,
    /// Memo of the commit identity derived for this branch. The branch
    /// entity and origin are pure functions of (subject, name, profile,
    /// issuer), but deriving them costs blake3 hashes, a base58 render,
    /// and a URI parse — previously paid on every commit. Keyed by the
    /// (profile, issuer) pair so a branch handle driven under a different
    /// authority re-derives rather than serving a stale identity.
    identity_cache: Arc<Mutex<Option<CommitIdentity>>>,
    /// Memo of the schema metadata every query folds into its overlay.
    /// Deriving it hashes and base58-renders the replica, branch, and
    /// revision entities, and it is asked for on every query, yet it only
    /// changes with the profile or the head. Keyed by both, so a handle
    /// under another profile or at another head re-derives.
    metadata_cache: MetadataMemo,
    /// Memo of the metadata a query layer over this branch alone folds
    /// into its overlay: this branch's, the registry's self-description,
    /// and the session's. Keyed by profile, operator, and head.
    layer_metadata_cache: LayerMetadataMemo,
    /// Which address answered last, per peer, as the host's connection to
    /// it records it. Filled when the branch resolves its upstreams, and
    /// shared by every handle of the branch, so a remote built from a route
    /// fails over as the host's connection does rather than starting afresh.
    answers: Answers,
    /// Where the environment this branch was opened through hydrates its
    /// subject's blocks from: the branch registered there when it opened
    /// (see [`Routes`](crate::Routes)), and lends a route there for an
    /// operation that reads a remote it does not track.
    routes: crate::Routes,
    /// What every handle of this branch in the environment shares as its
    /// writer: the lock the head moves under, and the head the writer's
    /// last pull adopted. See [`Writer`].
    writer: Arc<Writer>,
}

/// Which address answered last, per peer: the record each of the host's
/// connections keeps, collected as a branch connects.
pub(crate) type Answers = Arc<Mutex<HashMap<Entity, Arc<AtomicUsize>>>>;

/// Refuses a head held in `cell` that this release cannot read
/// ([`Revision::readable`]): a newer release wrote it, and its tree is not
/// read here. Nothing is read or written for a refused head.
pub(crate) fn readable(cell: &Cell<Revision>) -> Result<(), ResolveError> {
    cell.inspect(readable_head).unwrap_or(Ok(()))
}

/// Refuses `head` when this release cannot read it.
pub(crate) fn readable_head(head: &Revision) -> Result<(), ResolveError> {
    head.readable().map_err(unreadable)
}

/// Resolve the head `cell` holds, refusing one this release cannot read
/// ([`Revision::readable`]) without taking it: the head is checked before
/// it enters the cell, so no handle ever holds a refused head, and a read
/// or commit through one later is refused again rather than reading the
/// newer tree. Every resolve into a branch handle's head cell goes through
/// here, and a write that waits for the head it finds lands with it
/// ([`Shown::found`]).
pub(crate) async fn resolve_readable<Env>(
    cell: &Cell<Revision>,
    shown: &Shown,
    env: &Env,
) -> Result<(), ResolveError>
where
    Env: Provider<memory::Resolve>,
{
    let show = |read: &mut dyn FnMut()| {
        shown.found(|| {
            read();
            cell.content()
        })
    };
    cell.resolve().perform_as(env, readable_head, show).await
}

/// The error a head this release does not read is refused with.
pub(crate) fn unreadable(error: HistoryError) -> ResolveError {
    match error {
        HistoryError::NewerFormat { level, reads_up_to } => {
            ResolveError::NewerFormat { level, reads_up_to }
        }
        HistoryError::UnknownField { code } => ResolveError::UnknownField { code },
        other => ResolveError::MalformedHead(other.to_string()),
    }
}

/// Every place content a branch tracking `tracked` holds by reference may
/// live, in the order to try them: the routes at a peer among its pulls and
/// then its pushes, reachable or not, then the peers it synced with once
/// without tracking them. Each remote reaches its peer through the record
/// of the host's connection to it, in `answers`, where there is one.
pub(crate) fn fallbacks_of(
    tracked: &Tracking,
    host: &Subject,
    answers: &Answers,
) -> Vec<RemoteFallback> {
    let answers = answers.lock().unwrap_or_else(|poison| poison.into_inner());
    let sharing = |upstream: Upstream| match upstream {
        Upstream::Remote {
            remote,
            branch,
            tree,
        } => match answers.get(remote.peer()) {
            Some(answered) => Upstream::Remote {
                remote: remote.sharing(answered.clone()),
                branch,
                tree,
            },
            None => Upstream::Remote {
                remote,
                branch,
                tree,
            },
        },
        upstream => upstream,
    };
    let tracked_routes = tracked.resolved.iter().flat_map(|resolved| {
        resolved
            .pulls
            .iter()
            .chain(resolved.pushes.iter())
            .filter(|route| !matches!(route, Route::Local { .. }))
    });
    let synced_routes = tracked.synced.iter().map(|synced| &synced.route);
    let mut routes: Vec<RemoteFallback> = Vec::new();
    for route in tracked_routes.chain(synced_routes) {
        let fallback = sharing(route.upstream(host, None)).fallback();
        if matches!(fallback, RemoteFallback::None) {
            continue;
        }
        routes.push(fallback);
    }
    routes
}

/// The writers of the branches open through an environment, by branch.
/// Weak, so a writer lives as long as some handle of its branch does.
pub(crate) type Writers = Mutex<HashMap<String, Weak<Writer>>>;

/// The writer of a branch in an environment, shared by every handle of
/// the branch opened through it, and through any environment that shares
/// its held caches (a session of a peer): they write to one archive, so
/// their handles must take turns moving the head, whichever of them mints
/// the edition.
#[derive(Debug)]
pub(crate) struct Writer {
    /// Held while the head moves, by a commit, a pull or a reset, so two
    /// of them by this writer never mint the same edition.
    lock: AsyncMutex<()>,
    /// The head the last pull through any handle landed. A fast-forward
    /// adopts a revision another writer issued, so a commit cannot tell
    /// from the issuer alone that such a head is its own writer's doing;
    /// this record can.
    adopted: Mutex<Option<Version>>,
    /// What the branch's head names and none of its remotes holds, as the
    /// bases cell was last read or written through any handle: each handle
    /// caches the cell for itself, and a value one of them set aside is set
    /// aside for all.
    held_nowhere: Mutex<Arc<Listed>>,
    /// Where the branch's blocks come from, as any handle last learned it.
    tracked: Tracked,
}

impl Writer {
    fn new() -> Self {
        Self {
            lock: AsyncMutex::new(()),
            adopted: Mutex::new(None),
            held_nowhere: Mutex::default(),
            tracked: Tracked::default(),
        }
    }

    /// Where the branch's blocks come from: one record for every handle,
    /// told by each what its tracking cell is answered.
    pub(crate) fn tracked(&self) -> &Tracked {
        &self.tracked
    }

    /// The writer of the branch `key` names among `writers`, shared with
    /// every handle of it that is open through the environments that hold
    /// `writers` (see [`HeldCaches::writer`](crate::HeldCaches)).
    ///
    /// Two environments that hold nothing in common do not share a
    /// writer; a race between them as one issuer is a writer racing
    /// itself, which a merging commit refuses rather than mint an edition
    /// twice (see `merge`). An environment that holds nothing, such as a
    /// bare storage provider, gives every handle a writer of its own, as
    /// two environments would.
    pub(crate) fn among(writers: &Writers, key: String) -> Arc<Self> {
        let mut writers = writers.lock().unwrap_or_else(|poison| poison.into_inner());
        if let Some(writer) = writers.get(&key).and_then(Weak::upgrade) {
            return writer;
        }
        // Drop the entries of branches no handle is open for any more.
        writers.retain(|_, writer| writer.strong_count() > 0);
        let writer = Arc::new(Self::new());
        writers.insert(key, Arc::downgrade(&writer));
        writer
    }

    /// Hold the writer while moving the head. Not re-entrant: a holder
    /// must not take it again.
    pub(crate) async fn lock(&self) -> AsyncMutexGuard<'_, ()> {
        self.lock.lock().await
    }

    /// What the branch's head names and none of its remotes holds.
    pub(crate) fn held_nowhere(&self) -> Arc<Listed> {
        self.held_nowhere
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .clone()
    }

    /// Take `list` for what is held nowhere.
    pub(crate) fn list_held_nowhere(&self, list: &[SetAside]) {
        *self
            .held_nowhere
            .lock()
            .unwrap_or_else(|poison| poison.into_inner()) = Arc::new(Listed::from(list));
    }

    /// The head the writer's last pull landed, if any.
    pub(crate) fn adopted(&self) -> Option<Version> {
        *self
            .adopted
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
    }

    /// Record the head a pull just landed.
    pub(crate) fn adopt(&self, version: Version) {
        *self
            .adopted
            .lock()
            .unwrap_or_else(|poison| poison.into_inner()) = Some(version);
    }
}

impl Branch {
    /// The metadata a query layer over this branch alone folds in at
    /// `revision`, as `derive` computes it (`heads` computing its
    /// revision facts alone), reused while the profile, operator, and
    /// revision are those it was derived under. Shared rather than copied: every
    /// query over the branch reads the same facts.
    ///
    /// Only the revision facts move with the head, so the rest is kept
    /// as a line of its own while the profile and operator stay, and a
    /// new head copies it and adds its revision rather than keying every
    /// fact again.
    pub(crate) fn layer_metadata(
        &self,
        operator: &Capability<Operator>,
        revision: Option<&Revision>,
        derive: impl FnOnce() -> (Changes, Changes),
        heads: impl FnOnce() -> Changes,
    ) -> Ephemeral {
        let profile = operator.profile();
        let did = operator.did();
        let mut cache = self
            .layer_metadata_cache
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        let fixed = match cache.as_ref() {
            Some(memo) if memo.profile == *profile && memo.operator == did => {
                if memo.revision.as_ref() == revision {
                    return memo.metadata.clone();
                }
                Some(memo.fixed.clone())
            }
            _ => None,
        };
        let (fixed, heads) = match fixed {
            Some(fixed) => (fixed, heads()),
            None => {
                let (changes, heads) = derive();
                (Ephemeral::holding(changes), heads)
            }
        };
        let metadata = fixed.extending(heads);
        *cache = Some(LayerMetadata {
            profile: profile.clone(),
            operator: did,
            revision: revision.cloned(),
            fixed,
            metadata: metadata.clone(),
        });
        metadata
    }
}

/// A branch's metadata memo: the profile and head it was derived under,
/// and what was derived.
pub(crate) use metadata::BranchMetadata;

type MetadataMemo = Arc<Mutex<Option<(Did, Option<Revision>, BranchMetadata)>>>;

/// A single-branch query layer's metadata memo.
pub(crate) type LayerMetadataMemo = Arc<Mutex<Option<LayerMetadata>>>;

/// What [`Branch::layer_metadata`] keeps: the profile, operator, and
/// head the metadata was derived under, the part of it that does not
/// move with the head, and the whole.
#[derive(Debug)]
pub(crate) struct LayerMetadata {
    profile: Did,
    operator: Did,
    revision: Option<Revision>,
    fixed: Ephemeral,
    metadata: Ephemeral,
}

/// A memoized commit identity: the (profile, issuer) inputs it was derived
/// from, and the derived branch entity and origin. See
/// [`Branch::commit_identity`].
#[derive(Debug)]
struct CommitIdentity {
    profile: Did,
    issuer: Did,
    entity: Entity,
    origin: Origin,
}

impl Branch {
    /// Returns the branch name.
    pub fn name(&self) -> &str {
        self.reference.name()
    }

    /// The branch's ephemeral line: assert or retract session facts
    /// that every read of this branch observes but no commit
    /// persists. See [`Ephemeral`].
    pub fn overlay(&self) -> &Ephemeral {
        &self.overlay
    }

    /// What a write is shown under, and a poll takes its state under.
    pub(crate) fn shown(&self) -> &Shown {
        &self.shown
    }

    /// The tree a live query walked whole, from nothing.
    pub(crate) fn walked(&self) -> &subscription::Walked {
        &self.walked
    }

    /// Returns the current revision of this branch, or `None` if the branch
    /// has no commits yet (equivalent to an orphan branch in git).
    pub fn revision(&self) -> Option<Revision> {
        self.revision.content()
    }

    /// The upstreams this branch pulls from, as last resolved: a bare
    /// [`pull`](Self::pull) takes from every one.
    pub fn pulls(&self) -> Upstreams {
        self.sharing(self.tracked().pulls(&self.subject()))
    }

    /// The upstreams this branch pushes to, as last resolved: a bare
    /// [`push`](Self::push) goes to every one.
    pub fn pushes(&self) -> Upstreams {
        self.sharing(self.tracked().pushes(&self.subject()))
    }

    /// `upstream`, reaching its peer through the record of the host's
    /// connection to it when it is a remote the branch has connected to.
    fn sharing_one(&self, upstream: Upstream) -> Upstream {
        let Upstream::Remote {
            remote,
            branch,
            tree,
        } = upstream
        else {
            return upstream;
        };
        let answers = self
            .answers
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        let remote = match answers.get(remote.peer()) {
            Some(answered) => remote.sharing(answered.clone()),
            None => remote,
        };
        Upstream::Remote {
            remote,
            branch,
            tree,
        }
    }

    /// `upstreams`, with each remote reaching its peer through the record
    /// of the host's connection to it, where the branch has connected.
    pub(crate) fn sharing(&self, upstreams: Upstreams) -> Upstreams {
        let answers = self
            .answers
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        if answers.is_empty() {
            return upstreams;
        }
        upstreams
            .iter()
            .cloned()
            .map(|upstream| match upstream {
                Upstream::Remote {
                    remote,
                    branch,
                    tree,
                } => match answers.get(remote.peer()) {
                    Some(answered) => Upstream::Remote {
                        remote: remote.sharing(answered.clone()),
                        branch,
                        tree,
                    },
                    None => Upstream::Remote {
                        remote,
                        branch,
                        tree,
                    },
                },
                upstream => upstream,
            })
            .collect()
    }

    /// Record that the host's connection to `peer` keeps `answered`.
    pub(crate) fn connected(&self, peer: Entity, answered: Arc<AtomicUsize>) {
        self.answers
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .insert(peer, answered);
    }

    /// This branch's writer in the environment it was opened through: the
    /// lock a commit, a pull or a reset holds while it moves the head, and
    /// the head the last pull adopted. Every handle of the branch opened
    /// through that environment shares it, so a commit and a pull by one
    /// writer take turns instead of minting the same edition twice.
    pub(crate) fn writer(&self) -> Arc<Writer> {
        self.writer.clone()
    }

    /// The writer shared by every handle of the branch `reference` names
    /// that is open through `env`, or through an environment sharing what
    /// `env` holds.
    pub(crate) fn writer_of<Env: Holds>(env: &Env, reference: &BranchReference) -> Arc<Writer> {
        crate::HeldCaches::of(env).writer(format!("{}:{}", reference.subject(), reference.name()))
    }

    /// Where content this branch holds by reference lives: an upstream at a
    /// peer, or else a peer this branch pulled from once without tracking
    /// it, whose tree it may have adopted unread.
    ///
    /// Reads do not ask this: the environment hydrates them from the routes
    /// the branch registered (see [`Routes`](crate::Routes)). It is for what
    /// needs the route itself, such as naming the remote a failure came
    /// from, or walking a download from it.
    pub(crate) fn fallback(&self) -> RemoteFallback {
        let tracked = self.tracked();
        let host = self.subject();
        if let Some(route) = tracked.first_remote_route() {
            return self.sharing_one(route.upstream(&host, None)).fallback();
        }
        tracked
            .synced
            .iter()
            .map(|synced| synced.route.upstream(&host, None).fallback())
            .find(|fallback| !matches!(fallback, RemoteFallback::None))
            .unwrap_or(RemoteFallback::None)
    }

    /// The routes the environment this branch was opened through hydrates
    /// its subject's blocks from.
    pub(crate) fn routes(&self) -> &crate::Routes {
        &self.routes
    }

    /// Every upstream, pulled from or pushed to.
    pub fn upstreams(&self) -> Upstreams {
        self.pulls()
            .iter()
            .chain(self.pushes().iter())
            .cloned()
            .collect()
    }

    /// Whether this branch pulls from or pushes to a branch at a peer, one
    /// that could not be resolved included.
    pub(crate) fn has_remote(&self) -> bool {
        let upstreams = self.upstreams();
        upstreams
            .iter()
            .any(|upstream| !matches!(upstream, Upstream::Local { .. }))
    }

    /// What this branch's tracking cell holds.
    pub(crate) fn tracked(&self) -> Tracking {
        self.tracking.content().unwrap_or_default()
    }

    /// This branch's tracking cell.
    pub(crate) fn tracking(&self) -> &Cell<Tracking> {
        &self.tracking
    }

    /// What this branch's bases cell holds.
    pub(crate) fn based(&self) -> upstream::Bases {
        self.bases.content().unwrap_or_default()
    }

    /// This branch's bases cell.
    pub(crate) fn bases(&self) -> &Cell<upstream::Bases> {
        &self.bases
    }

    /// Re-resolve this handle's head and upstream from storage, updating its
    /// caches to the current versions.
    ///
    /// The recovery path for a stale handle. [`pull`](Self::pull) publishes the
    /// new head CAS'd against the version it merged from; if a concurrent write
    /// advanced the head in between, that publish fails with a version mismatch
    /// rather than clobbering the concurrent change. A caller that hits such a
    /// mismatch calls `refresh` to pick up the current head, then re-pulls —
    /// the re-pull merges from the now-current snapshot and its blocks are
    /// already in the local archive, so it does not re-hit the network for what
    /// the first attempt already fetched.
    pub async fn refresh<Env>(&self, env: &Env) -> Result<(), ResolveError>
    where
        Env: Provider<memory::Resolve> + ConditionalSync,
    {
        resolve_readable(&self.revision, &self.shown, env).await?;
        self.tracking.resolve().perform(env).await?;
        self.bases.resolve().perform(env).await?;
        self.load_dropped();
        self.load_held_nowhere();
        Ok(())
    }

    /// Take the head another writer moved under a commit of this handle, for
    /// the commit to try again on, with the records that writer kept of the
    /// merges it dropped: it may write under this handle's own identity from
    /// another process, and then this handle's next revision has them to
    /// carry. It saved them before the head that won, so they are read after
    /// the head: read before it, they could miss those of a head that moved
    /// in between. Both reads are of this replica's own storage.
    pub(crate) async fn catch_up<Env>(&self, env: &Env) -> Result<(), ResolveError>
    where
        Env: Provider<memory::Resolve> + ConditionalSync,
    {
        resolve_readable(&self.revision, &self.shown, env).await?;
        self.bases.resolve().perform(env).await?;
        self.load_dropped();
        self.load_held_nowhere();
        Ok(())
    }

    /// Returns the DID of the host repository.
    pub fn of(&self) -> &Did {
        self.reference.of()
    }

    /// The subject (repository) this branch lives in.
    pub fn subject(&self) -> Subject {
        self.reference.subject()
    }

    /// Archive capability for this branch's subject.
    pub fn archive(&self) -> ArchiveScope {
        ArchiveScope::new(self.subject())
    }

    /// The recorded claim lineage at this branch's current revision, which
    /// powers claim-level conflict detection (see
    /// [`dialog_corpus::history::causality`]).
    ///
    /// History records live in the same tree as the data, so this reads the
    /// history region of the current revision's tree. A read that misses
    /// locally hydrates through the env exactly as a fact read does, so a
    /// replica that materialized only the operational regions fetches the
    /// history it turns out to need. A repository none of whose open
    /// branches tracks a remote reads purely locally.
    pub fn history<'a, Env>(&self, env: &'a Env) -> TreeHistory<&'a Env>
    where
        Env: Provider<ArchiveLoad>
            + Provider<nodes::Write<CorpusNode>>
            + ConditionalSync
            + Provider<nodes::Read<CorpusNode>>
            + Provider<nodes::Preload<CorpusNode>>
            + ConditionalSync
            + Provider<BlobLoad>
            + Holds
            + ConditionalSync
            + ?Sized,
    {
        Live::from(self).pin().history(env)
    }

    /// The branch's committed history, newest first — at most `limit`
    /// entries of `(version, record)`, every revision before any of its
    /// ancestors (see [`dialog_corpus::history::log`]). A branch with
    /// no commits logs nothing; unreplicated ancestry truncates the walk
    /// rather than failing it. Each record was verified on read, so the
    /// attribution it reports is the issuer's own signed claim.
    pub async fn log<Env>(
        &self,
        env: &Env,
        limit: usize,
    ) -> Result<Vec<(Version, RevisionRecord)>, DialogCorpusError>
    where
        Env: Provider<ArchiveLoad>
            + Provider<nodes::Write<CorpusNode>>
            + ConditionalSync
            + Provider<nodes::Read<CorpusNode>>
            + Provider<nodes::Preload<CorpusNode>>
            + ConditionalSync
            + Provider<BlobLoad>
            + Holds
            + ConditionalSync
            + ?Sized,
    {
        Live::from(self).pin().log(env, limit).await
    }

    /// Export all facts from this branch to the given exporter.
    pub fn export<E: Exporter>(&self, exporter: E) -> Export<'_, E> {
        Export::new(self, exporter)
    }

    /// Import facts into this branch from the given importer.
    ///
    /// What [`export`](Self::export) wrote goes back in, rules and other
    /// definitions among it. The file is not trusted: what a commit would not
    /// take from an application, or not install as a rule, stays out, the rest
    /// goes in as one commit, and [`ImportedFacts::left_out`] says what stayed
    /// out and why.
    pub fn import<I: Importer>(&self, importer: I) -> Import<'_, I> {
        Import::new(self, importer)
    }

    /// Query with an application. Shortcut for `branch.query().select(query)`.
    pub fn select<Q: Application>(&self, query: Q) -> SelectQuery<'_, Q> {
        SelectQuery::new(self, query)
    }

    /// A shared handle to this branch's node cache: the one every tree read
    /// through the environment it was opened with keeps its nodes in.
    #[cfg(test)]
    pub(crate) fn node_cache(&self) -> CorpusCache {
        self.node_cache.clone()
    }

    /// Shared handles to every cache this branch carries, for a
    /// [`Snapshot`](crate::Snapshot) minted from it to read and commit
    /// through. All content- or version-addressed, so sharing them
    /// never serves a stale entry.
    pub(crate) fn caches(&self) -> Caches {
        Caches {
            nodes: self.node_cache.clone(),
            spills: self.spill_cache.clone(),
            rules: self.rule_cache.clone(),
            plans: self.plan_cache.clone(),
            causality: self.causality_cache.clone(),
            contexts: self.context_cache.clone(),
            records: self.record_cache.clone(),
            rewrites: self.rewrite_cache.clone(),
            spine: self.spine.clone(),
            metadata: self.layer_metadata_cache.clone(),
            owed: self.owed.clear(),
            dropped: self.dropped.clone(),
            limits: self.cache_limits,
        }
    }

    /// The live-spine slot this branch's commits reuse.
    pub(crate) fn spine(&self) -> &dialog_corpus::SpineSlot {
        &self.spine
    }

    /// A shared handle to this branch's spilled-value block cache, handed to
    /// each select so spilled reads stay warm across queries.
    pub(crate) fn spill_cache(&self) -> SpillCache {
        self.spill_cache.clone()
    }

    /// A shared handle to this branch's deductive-rule cache.
    pub(crate) fn induction_cell(&self) -> &Cell<Revision> {
        &self.induction
    }

    /// What the inductive rules owe the durable layers.
    pub(crate) fn owed(&self) -> &induction::OwedCell {
        &self.owed
    }

    pub(crate) fn rule_cache(&self) -> SharedRuleCache {
        self.rule_cache.clone()
    }

    /// The rule that `body` is, a value this branch holds as the definition of
    /// `entity`; or why it is none that deduces here. A read of the branch
    /// compiles the same rules, and each is compiled once for both, and for
    /// every branch of an environment. Whether the branch holds it is for the
    /// caller to know.
    pub fn rule_of(&self, entity: &Entity, body: &Value) -> Result<DeductiveRule, RuleError> {
        match self.rule_cache.judged(entity, body)? {
            Hydrated::Deductive(rule) => Ok(rule),
            _ => Err(RuleError::Undecodable {
                reason: "it is not a rule that deduces".into(),
            }),
        }
    }

    /// A shared handle to this branch's deductive-rule plan cache.
    pub(crate) fn plan_cache(&self) -> PlanCache {
        self.plan_cache.clone()
    }

    /// A shared handle to this branch's causal-verdict memo. Resolve
    /// conflicts through it — `branch.causality().causality(a, b,
    /// &branch.history(env))` — and the DAG walk behind a verdict is
    /// paid once per distinct question rather than once per caller.
    pub fn causality(&self) -> CausalityCache {
        self.causality_cache.clone()
    }

    /// A shared handle to this branch's causal-context memo: the full
    /// context of each head it has resolved, by head version. A head
    /// carries only its active set, so this is where the whole context of
    /// a head is read from. Pull reads the local head's context through it
    /// (on the first miss, from the head's tree's context region, or by
    /// one O(ancestry) walk for a head minted before heads carried
    /// contexts) and writes the successor head's context back, derived
    /// incrementally — so steady-state sync never re-reads it.
    pub fn contexts(&self) -> ContextCache {
        self.context_cache.clone()
    }

    /// A shared handle to this branch's verified-record memo.
    pub(crate) fn records(&self) -> RecordCache {
        self.record_cache.clone()
    }

    /// A shared handle to this branch's memo of trees rewritten under the
    /// current band, by the root of the tree they rewrite.
    pub(crate) fn rewrites(&self) -> dialog_search_tree::Cache<NodeHash, NodeHash> {
        self.rewrite_cache.clone()
    }

    /// The branch entity and version-control origin this branch commits
    /// under, for the given (profile, issuer) pair — memoized, since the
    /// derivation (blake3 + base58 + URI parse) is a pure function of its
    /// inputs and the pair is stable for the lifetime of a session.
    pub(crate) fn commit_identity(&self, profile: &Did, issuer: &Did) -> (Entity, Origin) {
        let mut memo = self
            .identity_cache
            .lock()
            .expect("commit identity memo poisoned");
        if let Some(identity) = memo.as_ref()
            && identity.profile == *profile
            && identity.issuer == *issuer
        {
            return (identity.entity.clone(), identity.origin);
        }
        let entity = crate::branch_of(self.of(), profile, self.name());
        let origin = crate::origin_of(&entity, issuer);
        *memo = Some(CommitIdentity {
            profile: profile.clone(),
            issuer: issuer.clone(),
            entity: entity.clone(),
            origin,
        });
        (entity, origin)
    }
}
