//! Repository layer for Dialog-DB.
//!
//! This crate layers a capability-based repository abstraction on top of
//! the operator (`dialog-peer`) and effect (`dialog-effects`) crates.
//! It provides:
//!
//! - [`Repository`] — a subject-scoped handle over a space, generic over
//!   the credential type so the same surface covers both signers (full
//!   access, can delegate) and verifiers (read-only).
//! - [`RepositoryExt`] on `SpaceHandle` — `.open()` / `.load()` /
//!   `.create()` commands that turn into `Repository` values once
//!   performed against an operator.
//! - [`Cell`], [`Retain`], and their `Publish` / `Resolve` commands —
//!   transactional memory cells with built-in edition tracking, plus
//!   `.fork(&address)` variants that retarget the same commands at a
//!   remote site.
//! - [`load_or_hydrate`] — how an environment answers a tree's
//!   [`Load`](dialog_effects::archive::Load) of a block: from the local
//!   archive, or hydrated from the [`Routes`] the subject's open branches
//!   register.
//!
//! Branches, remotes, and sync operations build on this base in
//! follow-up crates / PRs.

#![warn(missing_docs)]
// The tests exercise the one-shot `.commit().publish().perform(..)` a
// commit used to be, which must keep failing on a lost race as it did;
// code outside them commits through `Branch::transact`.
#![cfg_attr(test, allow(deprecated))]
#![warn(clippy::absolute_paths)]
#![warn(clippy::default_trait_access)]
#![warn(clippy::fallible_impl_from)]
#![warn(clippy::panicking_unwrap)]
#![warn(clippy::unused_async)]
#![deny(clippy::partial_pub_fields)]
#![deny(clippy::unnecessary_self_imports)]
#![cfg_attr(not(test), warn(clippy::large_futures))]
#![cfg_attr(not(test), deny(clippy::panic))]

mod repository;
pub use repository::*;

/// Edits to a result tree whose nodes are named by their paths, and the
/// projection that produces them.
pub mod tree_edits;
pub use tree_edits::{
    ProjectedNode, Segment, TreeEdit, TreeEditError, TreeEditReason, TreeId, TreePosition,
    TreeProjection,
};

/// Attribute placement: which layer an attribute's facts live in.
pub mod placement;
pub use placement::{
    CONTROL, LayerDeclaration, LayerType, MEMORY, SESSION, control_layer, layer_branch_attr,
    layer_type_attr, memory_layer, revision_attr, selection_attr, session_layer,
};

/// A channel: a layer whose rows live one tick, with two ends.
pub mod channel;
pub use channel::Channel;

/// A stack: the primary branch and the layers its schema declares.
pub mod stack;
pub use stack::effect::{
    Command, Effect, EffectReport, Failure, Provider, answered_attr, failed_attr, invoked_attr,
    progress_attr, provided_attr, unhandled_attr,
};
pub use stack::holdings;
pub use stack::invoke::{Attempt, Invocation, InvocationReport, MAX_RERUNS};
pub use stack::{
    Arrivals, Backup, Durable, Layer, LayerBackup, OpenStack, OpenStackEnv, QueryHash, Stack,
    StackBatch, StackBatchPublish, StackCommit, StackEnv, StackPublish, StackTransaction,
    Subscriber, SyncEnv, SyncError, SyncStack,
};

/// Streaming-merge and tombstone helpers used by the query-session
/// composition layer.
pub(crate) mod layer;

/// Typed schema for query-time facts about a repository's structure
/// (origins, branches, branch revisions, sessions).
pub mod schema;

mod revision_ext;
pub use revision_ext::*;

/// Pluggable deductive-rule resolution seam for query sessions.
pub(crate) mod rules;

/// What a query left out, as it runs.
pub mod report;
pub use report::{Answered, Entry, Report, ReportStream};
pub use rules::error::RuleError;
pub use rules::{RuleCache, Transient};

pub use dialog_corpus::{Exporter, Importer};

/// Test helpers for setting up profiles, operators, repositories, and test data.
#[cfg(any(test, feature = "helpers"))]
pub mod helpers;
#[cfg(any(test, feature = "helpers"))]
pub use helpers::*;
