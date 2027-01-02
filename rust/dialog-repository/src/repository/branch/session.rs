use dialog_effects::archive::Load as ArchiveLoad;
use dialog_effects::blob::Load as BlobLoad;
use dialog_effects::blob::Read as BlobRead;
use dialog_search_tree::nodes;
use parking_lot::Mutex;
use std::borrow::Cow;
use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fmt;
use std::iter::once;

use super::context::successor;
use dialog_capability::{Capability, Fork, Provider, Resume, Subject};
use dialog_common::{Blake3Hash, Buffer, ConditionalSend, ConditionalSync, Held, Holds};
use dialog_corpus::history::{Edition, History as _, Origin, Version};
use dialog_corpus::selector::Constrained;
use dialog_corpus::tree::{ATTRIBUTE_STORAGE, CorpusNode, selector_range};
use dialog_corpus::{
    AtHand, AtMost, Changes, DialogCorpusError, EachAtHand, Entity, Estimate, Fact, FactStream,
    FactView, Holding, LayerIndex, Layered, Likelihood, Lookahead, Narrowest, Outlook, Overlaid,
    Preload, PreloadQueue, PreloadRequest, Select, SelectIn, Selector, SortKey, Speculation,
    Statement, sort_key,
};
use dialog_corpus::{Relation as CorpusRelation, Standing, Value};
use dialog_effects::archive::{ArchiveError, Get, Put};
use dialog_effects::authority::{Identify, Operator, OperatorExt as _};
use dialog_effects::memory::Resolve;
use dialog_query::attribute::declaration::{
    DecodedDeclaration, identifier_attr, revocation, revoked_attr, trigger_identifier,
};
use dialog_query::attribute::{Declaration, The};
use dialog_query::concept::descriptor::{ConceptDescriptor, ConceptFieldDescriptor};
use dialog_query::concept::query::fixpoint::Continuation;
use dialog_query::concept::query::{ConceptRules, Exact, Installed, PlanCache};
use dialog_query::definition::NamedDefinition;
use dialog_query::definition::syntax::SyntaxRule;
use dialog_query::error::EvaluationError;
use dialog_query::notation::{is_gathered, is_queried};
use dialog_query::planner::Conjunction;
use dialog_query::query::{Application, Output};
use dialog_query::recall::{BodyMemo, Memo};
use dialog_query::rule::deductive::together::Source as FactSource;
use dialog_query::rule::statement::{Reach, derives_entities, finding_attrs, on_entity};
use dialog_query::rule::warning::Warning;
use dialog_query::selection::Match;
use dialog_query::session::{
    Deepening, ProgramAnalysis, Quarantine, QuarantineReason, Tested, TypedCycle,
};
use dialog_query::source::{
    AsideEpoch, DerivesRelation, MissedCycle, PassedOver, SelectRules, SetAside, Settled, Unsettled,
};
use dialog_query::type_system::reads_concluded;
use dialog_query::unmade::{self, LeavesOut, Question};
use dialog_query::{DeductiveRule, InductiveRule, Negation, Premise, Proposition, Selection};
use dialog_search_tree::DialogSearchTreeError;
use dialog_search_tree::{Extents, KeyRanges, Manifest};
use futures_util::future::{join, join_all, try_join, try_join_all};
use futures_util::{FutureExt as _, StreamExt, TryStreamExt as _, poll, stream};
use std::future::Future;
use std::marker::PhantomData;
use std::pin::pin;
use std::ptr;
use std::slice;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering as AtomicOrdering};
use std::sync::{Arc, LazyLock};
use std::task::Poll;
use tokio::sync::OnceCell;

use super::held_nowhere::{held_nowhere_attr, listed};
use super::migrate::Ages;
use crate::CommitError;
use crate::REGISTRY;
use crate::layer::{
    Hidden, MergeKeys, Order, filter_hidden, merge_grouped, merge_grouped_in, newest_format,
    order_alike, runs_in_order,
};
use crate::placement::{is_channel, is_session, memory_layer, session_layer};
use crate::report::{Alike, Answered, Entry, Report};
use crate::repository::archive::{TreeEnv, erased};
use crate::repository::branch::missing::{Missing, Things};
use crate::repository::branch::select::line_manifest;
use crate::repository::branch::transaction::DurableLayer;
use crate::repository::branch::upgrade::left_behind;
use crate::repository::ephemeral::Window;
use crate::repository::fetch::{Driven, alongside};
use crate::repository::source::{Live, Source, View};
use crate::repository::{CellSettlement, ReadObservation};
#[cfg(test)]
use crate::rules::error::judged;
use crate::rules::error::need_unread;
use crate::rules::error::{
    Hydrated, RuleError, judge, judge_laid, laid, misindexed, source as rule_source, stored_as,
};
use crate::rules::graph::{
    Body, Found as Bodies, Lists, RuleGraph, RulesAt, builtin as builtin_graph,
};
#[cfg(test)]
use crate::rules::is_rule_attribute;
use crate::rules::reads_attr;
use crate::rules::source;
use crate::rules::{
    Before, FactsKey, Kept, Learned, LeftOut, RULE_FACTS, RuleDemand, RuleKey, RuleRead, Said,
    SaidOver, Selecting, SettledHere, SharedRuleCache, assemble, builtin, builtin_derived,
    builtin_deriving, bypassed_attr, conclusion_attr, derived_relation, derives_attr, derives_keys,
    derives_selector, dormant_attr, error_attr, head_onto, invalid_attr, is_body, own_body,
    quarantined_attr, rule_entities, source_attr, source_bodies, source_selector, sources_of,
    stored_source_selector, transient_attr, warning_attr,
};
use crate::schema::{
    Branch as BranchConcept, DidExt as _, Replica, Session, SessionBranch, session,
};
use crate::stack::durable::{Durables, Local, Pinned, judge as judge_read};
use crate::stack::layout::Layout;
use crate::{Branch, Ephemeral, Index as CorpusIndex, Moment, RemoteSite, Row, Snapshot, Staged};
use dialog_query::notation::{NAMESPACE, is_own};
use dialog_query::rule::source::{
    SourceMap, SourceMapError, body_variables, invalid_attr as source_invalid_attr, mapped,
};
use std::future::ready;
use std::mem::take;
use std::str::from_utf8;

/// A composable query over one or more lines (branches, snapshots)
/// plus an in-memory overlay.
///
/// `branch.query()` (or `snapshot.query()`) returns a `QueryLayer`
/// rooted at that line. From there:
///
/// - [`with`](Self::with) folds any [`Statement`] (a concept
///   instance, an attribute expression, a [`Changes`] batch) into the
///   overlay — its asserts/replaces surface alongside stored facts,
///   its retracts tombstone matching stored facts.
/// - [`join`](Self::join) merges in another branch, snapshot, or
///   `QueryLayer`.
/// - [`select`](Self::select) stages a query; `.perform(&env)` runs it.
///
/// All lines in the layer are peers — there is no distinguished
/// "primary". A query reads the union of every line's facts plus the
/// overlay.
///
/// # Auto-injected schema metadata
///
/// At `.perform(env)` the layer resolves the operator's identity via
/// [`Identify`] and folds in [`metadata`](Self::metadata): one
/// [`Replica`](crate::schema::Replica) + [`Branch`](crate::schema::Branch)
/// (+ [`BranchRevision`](crate::schema::BranchRevision) when committed)
/// per branch, a [`Replica`](crate::schema::Replica) per snapshot,
/// plus a single [`Session`]. Callers don't pass the profile or
/// operator DID, and nothing is written to any line's tree.
///
/// ```no_run
/// # use dialog_repository::{Branch, Snapshot};
/// # use dialog_query::query::Application;
/// # fn example<Q: Application>(branch: &Branch, snapshot: &Snapshot, query: Q, facts: dialog_corpus::Changes) {
/// let layer = branch
///     .query()
///     .join(snapshot)                 // another line
///     .with(facts);                   // user-asserted overlay facts
/// let staged = layer.select(query);   // `.perform(&env)` injects metadata
/// # let _ = staged;
/// # }
/// ```
///
/// A layer holds its lines live and pins them when a query is performed:
/// each `.select(..).perform(..)` reads the revision every line stood at
/// when it began, and the next reads the next (see
/// [`View`](crate::repository::source::View)).
#[derive(Default, Clone)]
pub struct QueryLayer<'a> {
    lines: Vec<Live<'a>>,
    /// The layers of a session read beside the lines, held out of line
    /// and `None` for a read of branches alone, so a plain read's query,
    /// and the stream that holds it, is no larger than it was before
    /// layers.
    layers: Option<Box<StackLayers<'a>>>,
    /// The changes laid over the read, with the store a query reads
    /// them from once one has built it (see [`overlay`](Self::overlay)).
    changes: LaidChanges,
}

impl fmt::Debug for QueryLayer<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("QueryLayer")
            .field("lines", &self.lines.len())
            .finish_non_exhaustive()
    }
}

/// The layers of a session a [`QueryLayer`] reads beside its lines.
#[derive(Default, Clone)]
struct StackLayers<'a> {
    /// Memory layers read beside the lines, live, each by the name a
    /// row's `in` binds to.
    memories: Vec<(Entity, &'a Ephemeral)>,
    /// The layers of a stack: its memory layers, read after `memories`,
    /// and its durable layers, read after `lines`, each by the name a
    /// row's `in` binds to, as the stack resolves them where the primary,
    /// as the query pins it, stands (see [`QueryLayer::resolve`]).
    layout: Option<&'a Layout>,
    /// Where a read of memory layers alone keeps the rule sets it
    /// assembles between queries (see [`QueryLayer::keeping`]).
    kept: Option<KeptRules>,
}

/// The rule sets reads of memory layers alone assemble, kept from one
/// query to the next.
///
/// A branch keeps the rule sets its queries assemble, each with its
/// plans, for as long as it is open. A read of memory layers alone has
/// no branch, and keeps them only while its query runs: the next query
/// decodes, compiles, analyses and plans every rule laid over it again,
/// which costs far more than answering it over a few facts. A caller
/// that asks many such queries by the same rules holds one of these and
/// hands it to each ([`QueryLayer::keeping`]).
///
/// A rule set kept here is served only to a read whose layers hold the
/// same rule facts as the read that assembled it (see
/// [`RuleKey`]), as a branch's is: a query laying other rules over its
/// read assembles its own. So what a query answers does not depend on
/// whether, or what, it keeps.
#[derive(Clone, Default)]
pub struct KeptRules {
    rules: SharedRuleCache,
    plans: PlanCache,
}

impl fmt::Debug for KeptRules {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.debug_struct("KeptRules").finish_non_exhaustive()
    }
}

impl KeptRules {
    /// Nothing kept yet.
    pub fn new() -> Self {
        Self::default()
    }

    /// Nothing kept yet but what each rule body read is, which is shared
    /// with this one. For reads that lay different rules, some of them the
    /// same: one keeps few rule sets for a relation, so reads that lay
    /// different rules each need their own, and a body is the same rule
    /// in all of them.
    pub fn beside(&self) -> Self {
        Self {
            rules: Arc::new(self.rules.beside()),
            plans: PlanCache::default(),
        }
    }
}

/// The lines a query env reads, owned: every tree line, pinned, plus
/// every memory layer, live. What a [`QueryLayer`] resolves to when a
/// query is performed, and what a [`Stack`](crate::Stack) hands its
/// induction.
#[derive(Default, Clone)]
pub(crate) struct Composite {
    pub(crate) sources: Vec<Source>,
    /// The memory layers, each by the name a row's `in` binds to.
    pub(crate) memories: Vec<(Entity, Ephemeral)>,
    /// The name a row of each of `sources` binds its `in` to, by index:
    /// a durable layer's. A line with none named here is named as
    /// [`QueryEnv::line_layer`] says.
    pub(crate) names: Vec<Option<Entity>>,
    /// The channels of the stack the composite is read through, by name,
    /// the loopback among them: a rule head landing in one is stimulus
    /// of the next round, as one landing in [`channel:`](crate::CHANNEL)
    /// is, and is never written into a layer.
    pub(crate) channels: Vec<Entity>,
    /// The first line's session overlay as the writes read with it leave
    /// it, read in its place: set when a read over no stack, where the
    /// overlay is what [`session:`](crate::SESSION) names, meets a share
    /// of `session:` (see [`absorb`](Self::absorb)). `None` reads the
    /// overlay live.
    pub(crate) session: Option<Ephemeral>,
    /// Each memory layer a share was absorbed into, by the handle the
    /// composite held before the first share (see [`absorb`](Self::absorb)):
    /// the stack's own layer, read live, not a copy taken then. Absorbing a
    /// share replaces the handle in [`memories`](Self::memories) with a new
    /// one and leaves the stack's layer as it is, so this one reads the
    /// layer without the transaction's shares, the same handle the commit's
    /// settlement reads through the stack's composite. A write is settled
    /// against the layers as they are without the transaction's shares, as
    /// its commit settles it, so a settlement reads these in place of the
    /// layers `memories` holds, and the first line's session overlay live.
    pub(crate) unshared: Vec<(Entity, Ephemeral)>,
    /// The deductive rules of `sources` as they stood before what arrived,
    /// in a read of the state before it did.
    pub(crate) earlier: Before,
}

impl Composite {
    /// A composite of one tree line.
    pub(crate) fn of(source: Source) -> Self {
        Self {
            sources: vec![source],
            ..Self::default()
        }
    }

    /// Read each durable layer of a stack's composite as `durables` hold
    /// it. The composite reads the primary first and each durable layer
    /// after it, in the layers' order.
    pub(crate) fn read_durables(&mut self, durables: &[DurableLayer]) {
        for (source, durable) in self.sources.iter_mut().skip(1).zip(durables) {
            *source = durable.source();
        }
    }

    /// Read each durable layer as a query does
    /// ([`DurableLayer::read`]): at its tree also where a commit missed a
    /// block of it.
    pub(crate) fn read_missed(&mut self, durables: &[DurableLayer]) {
        for (source, durable) in self.sources.iter_mut().skip(1).zip(durables) {
            *source = durable.read();
        }
    }

    /// Read none of `layers`, durable layers of a stack's composite: as the
    /// stack does once it holds them no more.
    pub(crate) fn drop_durables(&mut self, layers: &[Entity]) {
        let named = take(&mut self.names);
        let sources = take(&mut self.sources);
        for (source, name) in sources.into_iter().zip(named) {
            if !name.as_ref().is_some_and(|name| layers.contains(name)) {
                self.sources.push(source);
                self.names.push(name);
            }
        }
    }

    /// Read `share`, written into `layer`, as that layer with the share
    /// applied, as the publish lands it: a memory layer the composite
    /// holds, a session layer a stack's composite does not hold yet,
    /// read as the empty layer the publish creates, or, where none is
    /// named [`session:`](crate::SESSION), the first line's session
    /// overlay for a share of `session:`. A
    /// retraction of a row the layer holds removes that row alone, and
    /// one of a fact it does not hold hides the fact beneath it. `false`
    /// when the composite holds no such layer, and the share is to be
    /// read as a staged layer.
    ///
    /// The rows of `share` are written at `written`.
    pub(crate) fn absorb(&mut self, layer: &Entity, share: &Changes, written: Moment) -> bool {
        if let Some((_, memory)) = self.memories.iter_mut().find(|(held, _)| held == layer) {
            if !self.unshared.iter().any(|(held, _)| held == layer) {
                self.unshared.push((layer.clone(), memory.clone()));
            }
            *memory = memory.extending_at(share.clone(), written);
            return true;
        }
        // A stack, whose composite holds its own layer, `session:`,
        // creates a session layer it does not hold yet empty, and the
        // publish lands the share in it: it reads as that empty layer
        // with the share applied, as one the stack already held does.
        if is_session(layer)
            && self
                .memories
                .iter()
                .any(|(held, _)| *held == session_layer())
        {
            let created = Ephemeral::new();
            self.unshared.push((layer.clone(), created.clone()));
            self.memories
                .push((layer.clone(), created.extending_at(share.clone(), written)));
            return true;
        }
        if *layer != session_layer() {
            return false;
        }
        let extended = match (&self.session, self.sources.first()) {
            (Some(session), _) => session.extending_at(share.clone(), written),
            (None, Some(source)) => source.overlay().extending_at(share.clone(), written),
            (None, None) => return false,
        };
        self.session = Some(extended);
        true
    }
}

impl<'a> QueryLayer<'a> {
    /// An empty layer — no branches, no overlay.
    pub fn new() -> Self {
        Self::default()
    }

    /// Fold a [`Statement`] into this layer's overlay changes.
    ///
    /// `Changes` itself implements `Statement`, so `.with(changes)`
    /// merges an existing batch in. Any concept instance, attribute
    /// expression, or other `Statement` works too. Chainable.
    ///
    /// A deductive rule is a `Statement` too, so `.with(rule)` folds it
    /// into the overlay — the query resolves it as a transient rule
    /// without persisting it.
    ///
    /// A layer keeps the store its queries read these changes from (see
    /// [`overlay`](Self::overlay)), so a caller asking many queries by
    /// the same rules builds the layer of them once and
    /// [`join`](Self::join)s a clone of it to each read. Folding more in
    /// makes a layer with no store kept: no query of it reads what an
    /// earlier layer held.
    /// without persisting it. One that a commit would refuse for what it
    /// concludes (into a channel, into another layer, or an attribute
    /// Dialog-DB keeps) fails every select of this layer with
    /// [`EvaluationError::RefusedRule`], whether or not the select reads
    /// what the rule concludes.
    pub fn with<S: Statement>(mut self, statement: S) -> Self {
        // Laid over the read and never committed: nothing in it is kept
        // apart as the engine's (R39), so a copy of it committed is the
        // application's write.
        statement.assert(&mut Overlaid(self.changes.edit()));
        self
    }

    /// Keep the rule sets a query of this layer assembles in `kept`, and
    /// serve it the ones kept there: for a read of memory layers alone,
    /// which otherwise assembles them again for every query. A read of a
    /// branch or a snapshot keeps its rule sets with that line, and
    /// `kept` is left alone.
    pub fn keeping(mut self, kept: &KeptRules) -> Self {
        self.layers.get_or_insert_with(Box::default).kept = Some(kept.clone());
        self
    }

    /// What [`keeping`](Self::keeping) named, if anything.
    fn kept(&self) -> Option<KeptRules> {
        self.layers
            .as_deref()
            .and_then(|layers| layers.kept.clone())
    }

    /// Where a read of `views` remembers what the body of each rule laid
    /// over it is: the cache of its first line, or, for a read of memory
    /// layers alone, what [`keeping`](Self::keeping) named.
    fn judging(&self, views: &[View]) -> Option<SharedRuleCache> {
        views
            .first()
            .map(View::rule_cache)
            .or_else(|| self.kept().map(|kept| kept.rules))
    }

    /// Merge another layer in: union the lines, fold the other
    /// layer's changes via its `Statement` impl. Accepts anything
    /// convertible into a `QueryLayer` — a `&Branch`, a `&Snapshot`, or
    /// a `Changes`.
    ///
    /// A layer with no changes of its own that joins one built with
    /// [`with`](Self::with) shares that layer's changes, and the store
    /// kept of them, rather than copying them.
    pub fn join(mut self, other: impl Into<QueryLayer<'a>>) -> Self {
        let other = other.into();
        self.lines.extend(other.lines);
        if let Some(theirs) = other.layers {
            let ours = self.layers.get_or_insert_with(Box::default);
            ours.memories.extend(theirs.memories);
            ours.layout = ours.layout.or(theirs.layout);
            ours.kept = ours.kept.take().or(theirs.kept);
        }
        self.changes.lay(other.changes, |theirs, ours| {
            theirs.assert(&mut Overlaid(ours));
        });
        self
    }

    /// Read `memory` beside the lines, live, as the layer named `layer`:
    /// a layer of a session.
    pub(crate) fn with_memory(mut self, layer: Entity, memory: &'a Ephemeral) -> Self {
        self.layers
            .get_or_insert_with(Box::default)
            .memories
            .push((layer, memory));
        self
    }

    /// Read the layers of a stack beside the lines, each as the layer it
    /// is named: its memory layers, and its durable layers after the
    /// lines, as the stack resolves them where the primary, the first
    /// line, stands at the head a query pins it at (see
    /// [`resolve`](Self::resolve)).
    pub(crate) fn with_layout(mut self, layout: &'a Layout) -> Self {
        self.layers.get_or_insert_with(Box::default).layout = Some(layout);
        self
    }

    /// The layout of the stack read through, if any.
    fn layout(&self) -> Option<&'a Layout> {
        self.layers.as_deref().and_then(|layers| layers.layout)
    }

    /// The lines pinned as `views` (see [`pin`](Self::pin)), with the
    /// memory layers and the durable layers, owned: what one query
    /// reads. Through a stack, what each layer name stands for is what
    /// the primary, as `views` pin it, declares (see
    /// [`layout`](crate::stack::layout)), and each durable layer is read
    /// where that primary points it: where the stack last read them when
    /// it read them at that head, which costs comparisons of two trees;
    /// read again otherwise, once a head moved outside the stack (another
    /// stack or another handle wrote), so a read never reads a
    /// declaration or a pointer older than the primary it reads.
    pub(crate) async fn resolve(
        &self,
        views: Vec<View<'a>>,
        store: &dyn TreeEnv,
    ) -> Result<Composite, DialogCorpusError> {
        let pinned = match self.layout() {
            Some(layout) => {
                let primary = views.first().and_then(View::revision);
                let unread = |error: crate::CommitError| {
                    DialogCorpusError::Storage(format!("layer resolution: {error}"))
                };
                let durables = layout
                    .resolve(primary, store)
                    .await
                    .map_err(unread)?
                    .durables;
                let (pinned, _) = durables.at(primary, store).await.map_err(unread)?;
                Some((durables, pinned))
            }
            None => None,
        };
        Ok(self.composite(views, pinned))
    }

    /// The lines pinned as `views`, with the memory layers and, at
    /// `pinned`, the durable layers.
    fn composite(
        &self,
        views: Vec<View<'a>>,
        pinned: Option<(Arc<Durables>, Pinned)>,
    ) -> Composite {
        // Collected from the views alone, then extended: collecting the
        // pinned views can reuse their buffer, which a chained iterator does
        // not, so a read with no durable layer allocates nothing for it.
        let mut sources: Vec<Source> = views.into_iter().map(View::into_source).collect();
        let Some(layers) = self.layers.as_deref() else {
            return Composite {
                sources,
                ..Composite::default()
            };
        };
        // A line with no name reads as no entry at all, so a read with no
        // durable layer allocates nothing for the names.
        let names = match &pinned {
            Some((durables, pinned)) if !durables.layers().is_empty() => {
                let names = self
                    .lines
                    .iter()
                    .map(|_| None)
                    .chain(durables.layers().iter().cloned().map(Some))
                    .collect();
                sources.extend(durables.lines(pinned).iter().map(DurableLayer::read));
                names
            }
            _ => Vec::new(),
        };
        let mut memories: Vec<(Entity, Ephemeral)> = layers
            .memories
            .iter()
            .map(|(layer, memory)| (layer.clone(), (*memory).clone()))
            .collect();
        if let Some(layout) = layers.layout {
            memories.extend(layout.memories());
        }
        Composite {
            sources,
            memories,
            names,
            channels: Vec::new(),
            session: None,
            unshared: Vec::new(),
            earlier: None,
        }
    }

    /// The branches this layer reads from, in join order.
    pub fn branches(&self) -> Vec<&'a Branch> {
        self.lines.iter().filter_map(|line| line.branch()).collect()
    }

    /// The snapshots this layer reads from, in join order.
    pub fn snapshots(&self) -> Vec<&'a Snapshot> {
        self.lines
            .iter()
            .filter_map(|line| line.snapshot())
            .collect()
    }

    /// The caller-supplied overlay changes (no auto-injected metadata).
    pub fn changes(&self) -> &Changes {
        self.changes.changes()
    }

    /// The schema-metadata [`Changes`] for this layer: every branch's
    /// [`BranchMetadata`](super::metadata::BranchMetadata), every
    /// snapshot's [`Replica`](crate::schema::Replica), plus a single
    /// [`Session`] (with one cardinality-many `dialog.session/branch`
    /// per branch in scope — a snapshot is not a branch and gets none).
    ///
    /// `operator` (from [`Identify`]) supplies the profile + operator
    /// DIDs the schema entities are derived from. The lines are pinned
    /// here, so the revision facts name the heads as they stand now.
    pub fn metadata(&self, operator: &Capability<Operator>) -> Changes {
        let (mut changes, heads) = derive_metadata(&self.pin(), operator);
        changes.merge(heads);
        changes
    }

    /// Pin every line of this layer at the head it stands at now: what
    /// one query of the layer reads throughout. A durable layer is pinned
    /// already, and is not among them.
    pub(crate) fn pin(&self) -> Vec<View<'a>> {
        self.lines.iter().map(|line| line.pin()).collect()
    }

    /// The full per-query overlay: this layer's own
    /// [`changes`](Self::changes) with [`metadata`](Self::metadata)
    /// folded in. This is exactly what `.select(..).perform(..)`
    /// queries against alongside the branch streams.
    ///
    /// Held as a line, like a branch's session overlay, so it is read
    /// by range and named by its revision: every cache keyed by the
    /// layers a query reads keys by it too, and a query whose overlay
    /// holds the same facts as an earlier one's is served what the
    /// earlier one assembled. A layer that adds no changes of its own
    /// queries the metadata alone, which is then the branch's shared
    /// line rather than a new one built for every query.
    ///
    /// A layer with changes of its own keeps the store built of them,
    /// and it and its clones hand out the same one for as long as the
    /// metadata is the same: the same profile and operator, and for a
    /// read of lines the same heads. The store is this layer's to read:
    /// one written to is built again for the next query.
    ///
    /// The lines are pinned here; a query that has pinned them already
    /// takes the overlay for its views with
    /// [`overlay_at`](Self::overlay_at), so the revision facts name the
    /// heads the query reads.
    pub fn overlay(&self, operator: &Capability<Operator>) -> Ephemeral {
        self.overlay_at(&self.pin(), operator)
    }

    /// [`overlay`](Self::overlay) for the lines pinned as `views`.
    pub(crate) fn overlay_at(
        &self,
        views: &[View<'a>],
        operator: &Capability<Operator>,
    ) -> Ephemeral {
        if self.changes.changes().is_empty() {
            return shared_metadata(views, operator);
        }
        // A read of no line has the session's metadata, which the
        // profile and the operator name, so a store kept under them is
        // found without deriving it. A read of lines has its lines'
        // too, which its line names as a revision.
        let (under, metadata) = if views.is_empty() {
            let under = Under::Session {
                profile: operator.profile().clone(),
                operator: operator.did(),
            };
            (under, None)
        } else {
            let metadata = shared_metadata(views, operator);
            (Under::Metadata(metadata.revision()), Some(metadata))
        };
        self.changes.overlay(under, |changes| {
            let metadata = metadata.unwrap_or_else(|| shared_metadata(views, operator));
            let mut overlay = changes.clone();
            metadata.export().assert(&mut overlay);
            Ephemeral::holding(overlay)
        })
    }

    /// Stage a query application. Call `.perform(&operator)` to execute.
    pub fn select<Q: Application>(&self, query: Q) -> SelectQuery<'_, Q> {
        SelectQuery {
            layer: self.clone(),
            query,
        }
    }
}

/// A rule laid over a read that the store would refuse at a commit for what
/// it concludes ([`refused_laid`]): its entity, its body and why.
pub(crate) type RefusedLaid = (Entity, Value, RuleError);

/// The first rule `laid` holds, by its entity, that the store would refuse
/// at a commit for what it concludes: into a channel, into another layer, or
/// an attribute Dialog-DB keeps. `laid` holds what the caller of a read laid
/// over it, and `cache` remembers what each body is.
///
/// Asked once, before the read reads anything, and of the rule's own body
/// alone. Were it asked where the read reaches the rule, a rule a peer
/// synced could lead a read there that answered until then, and the read
/// would fail for what its caller cannot change.
///
/// Every read with a rule laid over it asks, so a sound rule is judged where
/// it is held.
pub(crate) fn refused_laid(
    laid: &Ephemeral,
    cache: Option<SharedRuleCache>,
) -> Option<RefusedLaid> {
    let refused = laid.each_of(rule_source(), |fact| {
        let body = &fact.is;
        if !is_body(body) {
            return None;
        }
        let judged = match &cache {
            Some(cache) => cache.judged_laid(&fact.of, body),
            None => judge_laid(&fact.of, body),
        };
        match judged {
            Err(
                reason @ (RuleError::ChannelConclusion { .. }
                | RuleError::Placed { .. }
                | RuleError::Reserved { .. }),
            ) => Some((fact.of.clone(), body.clone(), reason)),
            _ => None,
        }
    });
    refused
        .into_iter()
        .min_by(|(a, x, _), (b, y, _)| a.cmp(b).then_with(|| x.to_bytes().cmp(&y.to_bytes())))
}

/// The error of a read of `lines` over which `laid` lays the rule `refused`.
///
/// It says a variable as the caller wrote it, by the map laid with the rule.
/// Only where none is laid are the maps the lines hold read.
pub(crate) async fn refuse_laid(
    (rule, body, reason): RefusedLaid,
    laid: Ephemeral,
    lines: Vec<Source>,
    env: &Erased<'_>,
) -> EvaluationError {
    let map = reason.stored_variable().and_then(|name| {
        let maps = source::map_values(laid.scan(&source::maps_of(&rule)));
        source::pick(maps, &body_variables(&body)?, name)
    });
    let reason = match map {
        Some(map) => reason.written(&map),
        None => {
            let composite = Composite {
                sources: lines,
                ..Composite::default()
            };
            let env = QueryEnv::over(composite, laid, env);
            match env.said_boxed(&rule, reason).await {
                Ok(said) => said,
                Err(error) => return error,
            }
        }
    };
    EvaluationError::RefusedRule {
        rule: rule.to_string(),
        reason: reason.to_string(),
    }
}

/// [`QueryLayer::metadata`] held as a line, shared with every other
/// query over the same branch, profile, operator and revision.
pub(crate) fn shared_metadata(views: &[View<'_>], operator: &Capability<Operator>) -> Ephemeral {
    // Every query folds this in, and for a layer over one branch it
    // depends only on the profile, the operator and the revision, so the
    // branch keeps it: deriving it hashes and base58-renders entities
    // and re-parses both DIDs each time.
    if let [view] = views
        && let Some(branch) = view.named()
    {
        return branch.layer_metadata(
            operator,
            view.revision(),
            || derive_metadata(views, operator),
            || derive_heads(views, operator),
        );
    }
    let (mut changes, heads) = derive_metadata(views, operator);
    changes.merge(heads);
    Ephemeral::holding(changes)
}

/// The revision facts of [`derive_metadata`] alone: what a new head
/// adds to the facts that stay put.
fn derive_heads(views: &[View<'_>], operator: &Capability<Operator>) -> Changes {
    let mut heads = Changes::new();
    for view in views {
        if let Some(metadata) = view.branch_metadata(operator)
            && let Some(revision) = metadata.revision
        {
            revision.assert(&mut heads);
        }
    }
    heads
}

/// Derive what [`QueryLayer::metadata`] folds in for the lines pinned
/// as `views`, as the facts that stay put while the lines' heads move
/// and the revision facts that move with them.
fn derive_metadata(views: &[View<'_>], operator: &Capability<Operator>) -> (Changes, Changes) {
    let mut changes = Changes::new();
    let mut heads = Changes::new();

    let mut branch_entities = Vec::with_capacity(views.len());
    for view in views {
        if let Some(entity) = view.metadata(operator, &mut changes, &mut heads) {
            branch_entities.push(entity);
        }
    }

    // The registry describes itself here rather than in its own
    // tree: a branch registry that had to record itself would have
    // to exist before it could be created. Synthesizing the fact
    // means a listing sees `meta` like any other branch while
    // nothing about it is ever stored.
    //
    // One per repository in scope, since each has its own registry.
    let mut described = HashSet::new();
    for view in views {
        let subject = view.subject();
        if described.insert(subject.did().clone()) {
            let replica = Replica::new(operator.profile().clone(), subject.did().clone());
            BranchConcept::new(&replica, REGISTRY).assert(&mut changes);
        }
    }

    let session_entity = Session::entity();
    Session {
        this: session_entity.clone(),
        profile: session::Profile(operator.profile().this()),
        operator: session::Operator(operator.did().this()),
    }
    .assert(&mut changes);
    // One `SessionBranch` per branch — `dialog.session/branch` is
    // cardinality-many, so the entries accumulate on `db:session`.
    for branch_entity in branch_entities {
        SessionBranch {
            this: session_entity.clone(),
            branch: session::Branch(branch_entity),
        }
        .assert(&mut changes);
    }

    (changes, heads)
}

// A line's session overlay ([`Branch::overlay`], [`Snapshot::overlay`])
// is not folded here: [`QueryEnv`] reads it live at every evaluation,
// so every read path — `select`, `query`, transaction queries,
// subscription evaluations — sees session facts with no per-path
// wiring and no snapshot to go stale.
impl<'a> From<Live<'a>> for QueryLayer<'a> {
    fn from(line: Live<'a>) -> Self {
        Self {
            lines: vec![line],
            ..Self::default()
        }
    }
}

impl<'a> From<&'a Ephemeral> for QueryLayer<'a> {
    /// A memory layer read alone, as the session's own layer.
    fn from(memory: &'a Ephemeral) -> Self {
        Self {
            layers: Some(Box::new(StackLayers {
                memories: vec![(session_layer(), memory)],
                layout: None,
                kept: None,
            })),
            ..Self::default()
        }
    }
}

impl<'a> From<&'a Branch> for QueryLayer<'a> {
    fn from(branch: &'a Branch) -> Self {
        Self::from(Live::from(branch))
    }
}

impl<'a> From<&'a Snapshot> for QueryLayer<'a> {
    fn from(snapshot: &'a Snapshot) -> Self {
        Self::from(Live::from(snapshot))
    }
}

impl From<Changes> for QueryLayer<'_> {
    fn from(changes: Changes) -> Self {
        Self {
            changes: LaidChanges::given(changes),
            ..Self::default()
        }
    }
}

/// A query command ready to be performed against an environment.
pub struct SelectQuery<'a, Q> {
    layer: QueryLayer<'a>,
    query: Q,
}

impl<'a, Q> SelectQuery<'a, Q> {
    pub(crate) fn new(line: impl Into<Live<'a>>, query: Q) -> Self {
        Self {
            layer: QueryLayer::from(line.into()),
            query,
        }
    }
}

impl<'a, Q: Application> SelectQuery<'a, Q> {
    /// Execute the query, returning a stream of results.
    ///
    /// Resolves the operator's identity via [`Identify`], builds the
    /// query overlay (caller changes + auto-injected schema metadata)
    /// via [`QueryLayer::overlay`], lifts any retracts in it into
    /// tombstones, and unions every line's stream (tombstone-filtered)
    /// with the overlay.
    ///
    /// The rows come with the [`Report`] of what the query left out,
    /// readable at any point ([`Answered::report`]).
    #[inline(always)]
    pub fn perform<Env>(self, env: &'a Env) -> Answered<impl Output<Q::Conclusion> + 'a>
    where
        Env: Provider<BlobRead>
            + Provider<Get>
            + Provider<Put>
            + Provider<Resolve>
            + Provider<Identify>
            + Provider<ArchiveLoad>
            + Provider<nodes::Read<CorpusNode>>
            + Provider<nodes::Preload<CorpusNode>>
            + ConditionalSync
            + Provider<nodes::Write<CorpusNode>>
            + ConditionalSync
            + Provider<BlobLoad>
            + Provider<Preload>
            + Provider<Speculation>
            + Provider<Fork<RemoteSite, Resolve>>
            + Holds
            + ConditionalSync
            + 'static,
    {
        let SelectQuery { layer, query } = self;
        let report = Report::default();
        let reporting = report.clone();
        let finishing = report.finishing();
        Answered::new(
            async_stream::try_stream! {
                // Held until the body ends, by its last row or an error:
                // then the report is done.
                let _finishing = finishing;
                let operator = Identify
                    .perform(env)
                    .await
                    .map_err(|e| DialogCorpusError::Storage(format!("identify: {e}")))?;

                // The query's lines, pinned once here: every select the
                // query performs and the metadata it folds in name the
                // revisions the lines stood at now.
                let views = layer.pin();
                let overlay = layer.overlay_at(&views, &operator);
                if !layer.changes.changes().is_empty()
                    && let Some(refused) = refused_laid(&overlay, layer.judging(&views))
                {
                    let lines = views.iter().map(View::to_source).collect();
                    Err(Box::pin(refuse_laid(refused, overlay.clone(), lines, env)).await)?;
                }
                // Only a read through a stack resolves its layers, boxed
                // so a read through none carries no state for it.
                let composite = if layer.layout().is_some() {
                    Box::pin(layer.resolve(views, erased(env))).await?
                } else {
                    layer.composite(views, None)
                };
                let sources = composite.sources.clone();
                let query_env = QueryEnv::reporting(composite, overlay, env, reporting)
                    .keeping(layer.kept());
                let results = Box::pin(query.perform(&query_env));
                // The query's own stream drives the env's preload queue:
                // evaluator hints (its own and any concurrent evaluation's)
                // execute while this stream is polled, borrowing this same
                // env and ending with the stream. See
                // `crate::repository::fetch`.
                let queue = Provider::<Speculation>::execute(env, ()).await;
                let driven = Driven::new(results, sources, env, queue, query_env.ahead());
                for await result in driven {
                    yield result?;
                }
                query_env.settle_left_out().await;
            },
            report,
        )
    }
}

/// The runtime environment that bridges the layer's lines and
/// per-query overlay changes into the query engine's Provider bounds.
///
/// Built fresh on each `.perform(env)`; the environment reference
/// is never captured on the layer itself.
/// The capabilities every read runs on, as one trait object: the
/// query environment holds `&dyn Capabilities`, so the evaluator is
/// instantiated once for every environment that reads through it
/// rather than once per concrete peer type. Each instantiation names
/// the peer type in every nested future it builds, and a commit that
/// settles successions reaches the evaluator from every crate that
/// commits; erased, those names and copies collapse.
pub(crate) trait Capabilities:
    TreeEnv
    + Provider<nodes::Write<CorpusNode>>
    + ConditionalSync
    + Provider<BlobRead>
    + Provider<Get>
    + Provider<Put>
    + Provider<Resolve>
    + Provider<ArchiveLoad>
    + Provider<nodes::Read<CorpusNode>>
    + Provider<nodes::Preload<CorpusNode>>
    + ConditionalSync
    + Provider<nodes::Write<CorpusNode>>
    + ConditionalSync
    + Provider<BlobLoad>
    + Provider<Preload>
    + Provider<Fork<RemoteSite, Resolve>>
    + Holds
    + ConditionalSync
{
}

impl<T> Capabilities for T where
    T: TreeEnv
        + Provider<nodes::Write<CorpusNode>>
        + ConditionalSync
        + Provider<BlobRead>
        + Provider<Get>
        + Provider<Put>
        + Provider<Resolve>
        + Provider<ArchiveLoad>
        + Provider<nodes::Read<CorpusNode>>
        + Provider<nodes::Preload<CorpusNode>>
        + ConditionalSync
        + Provider<nodes::Write<CorpusNode>>
        + ConditionalSync
        + Provider<BlobLoad>
        + Provider<Preload>
        + Provider<Fork<RemoteSite, Resolve>>
        + Holds
        + ConditionalSync
{
}

/// A read's capabilities, erased: the type every query environment
/// holds its environment as.
pub(crate) type Erased<'e> = dyn Capabilities + 'e;

pub(crate) struct QueryEnv<'a> {
    /// Owned (cheaply cloned: shared caches) so the env's only
    /// lifetime is the underlying `env` reference. A poll/evaluation
    /// can then type its `QueryEnv` with the *named* env lifetime
    /// instead of a generator-local borrow — which is what keeps the
    /// enclosing future `Send`-general on native (two independent
    /// erased lifetimes in `QueryEnv<'0>: Provider<Select<'1>>` hit
    /// rustc's #100013 limitation; a named lifetime does not).
    sources: Vec<Source>,
    /// What the env reads beside its lines, held out of line and `None`
    /// for a read of branches alone, so a plain read's env, and every
    /// future and stream that holds one, is no larger than it was before
    /// layers.
    layered: Option<Arc<SessionLayers>>,
    /// The query's own overlay: caller-asserted facts and the
    /// auto-injected metadata, held as a line (see
    /// [`QueryLayer::overlay`]) and read under the lines' format.
    overlay: Ephemeral,
    /// A transaction's writes and dispatched transients, each held so a
    /// selector is a range read (see [`Staged`]) and shared, never
    /// copied, per query.
    layers: Vec<Staged>,
    /// The lines' format and the tombstones keyed under it, resolved on
    /// the first read (it needs the lines' tree roots) and shared by clones.
    format: Arc<OnceCell<Format>>,
    /// When present, every selector this environment executes —
    /// fact scans and rule-discovery reads alike — records its
    /// demanded range here. Subscriptions use the recorded cover to
    /// gate re-evaluation.
    demand: Option<crate::Demand>,
    /// Whether what the query this environment runs leaves out is
    /// reported into [`shared`](Self::shared) as it is found: a rule its
    /// derivation reaches that did not compile (see [`crate::report`]).
    reporting: bool,
    /// The cell this environment shares with its clones, one per query:
    /// every rule-discovery read it made, in order, which a rule set
    /// assembled here is recorded with, so a subscription reusing the
    /// set still records the reads as demand; and, when the environment
    /// reports, the query's report, which its rows hand to readers. One
    /// cell holds both, so a query reports at no allocation of its own.
    shared: Report,
    /// A polling subscription's retained fixpoint for one concept:
    /// attached to that concept's resolved rules so a recursive
    /// evaluation continues (or rebuilds into) the retained answer
    /// table instead of computing a throwaway one.
    fixpoint: Option<(Entity, Continuation)>,
    /// The `derives` key whose rules but these are left out (see
    /// [`only`](Self::only)).
    only: Option<Arc<(Entity, Vec<Entity>)>>,
    /// What the query asks for ahead of reading it, shared by clones.
    ahead: Arc<Ahead>,
    /// The per-query memo rule heads share their source body's rows
    /// through.
    memo: Memo,
    /// What a read with no line keeps of the rules it reads, for as long
    /// as the query runs: a branch keeps its rule sets in its own cache,
    /// and a read of memory layers alone has no branch, so without this
    /// it would assemble a concept's rule set again for every row that
    /// reads the concept. `None` where there is a line. Made when the
    /// read first keeps a rule, so a read handed the cache its caller
    /// keeps ([`QueryLayer::keeping`]) makes none to throw away.
    own: Option<Arc<OnceLock<SharedRuleCache>>>,
    /// The plans a read with no line keeps with the rule sets in `own`,
    /// where its caller keeps them between queries
    /// ([`QueryLayer::keeping`]). `None` otherwise: each rule set such a
    /// read assembles then has a plan cache of its own.
    plans: Option<PlanCache>,
    /// What a verdict on rules written reads this environment by, held
    /// apart so that an evaluation, which has none, is no larger for it
    /// ([`judging`](Self::judging), [`noting_unheld`](Self::noting_unheld)).
    verdict: Option<Arc<Verdict>>,
    /// The rules each recursion judged over this environment is evaluated
    /// without, by its concepts, where it keeps them
    /// ([`keeping_judged`](Self::keeping_judged)).
    judged: Option<Judgements>,
    /// The age some claims are read at in the place of their own
    /// ([`dating`](Self::dating)): of a migration alone.
    ages: Option<Arc<Ages>>,
    env: &'a Erased<'a>,
}

/// The rules each recursion is evaluated without, by its concepts, shared by
/// the clones of an environment.
type Judgements = Arc<Mutex<BTreeMap<Vec<Entity>, Vec<Quarantine>>>>;

/// How many of the rows left out alike are asked about one by one, where they
/// cannot be asked about together.
const ALONE: usize = 64;

/// What a query asks for ahead of reading it.
#[derive(Debug, Default)]
pub(crate) struct Ahead {
    /// Whether any line can fetch what it lacks (see
    /// [`Routes::fetches`](crate::Routes::fetches)): preload hints are
    /// refused when none can. Asked of the env's routes on the first hint.
    fetches: OnceLock<bool>,
    /// The env's own queue, once the query's rows are driven: nothing is
    /// taken before, as nobody would fetch it.
    ambient: OnceLock<Arc<PreloadQueue>>,
    /// How many blocks the env had fetched when the query began.
    began: OnceLock<u64>,
    /// The env's own queue, and how many blocks it had fetched when the poll
    /// the query is a part of began.
    poll: OnceLock<(Arc<PreloadQueue>, u64)>,
    /// The lookups of rows the query holds, and of the blocks its rules lie
    /// in ([`Likelihood::Needed`]). They are the query's own: no other evaluation drives them, and they end
    /// with it. Made for the first of them, as most queries hold none.
    needed: OnceLock<Box<PreloadQueue>>,
    /// How many rows each of the query's premises says it holds ahead
    /// ([`Holding`]), by its [place](Outlook::place). One that holds none is
    /// not listed.
    held: Mutex<BTreeMap<usize, usize>>,
    /// How many premises have a place.
    places: AtomicUsize,
    /// The rules each line stores, by the line's place, once a read of
    /// every rule has read them whole ([`QueryEnv::read_every_rule`]). The
    /// environments sharing this read the same lines at the same heads.
    rules: OnceCell<Vec<StoredRules>>,
}

/// The rules one line's committed tree stores, read whole.
#[derive(Debug, Default)]
struct StoredRules {
    /// The rules the `derives` index lists, by the attribute they conclude.
    deriving: HashMap<Entity, Vec<(Entity, Installed)>>,
    /// The bodies stored under each rule.
    bodies: HashMap<Entity, Vec<Value>>,
}

impl Ahead {
    /// Say that the query's rows are driven, beside the hints of `ambient`.
    pub(crate) fn drive(&self, ambient: Arc<PreloadQueue>) {
        self.began.get_or_init(|| ambient.fetched());
        let _ = self.ambient.set(ambient);
    }

    /// The next lookup of a row the query holds.
    pub(crate) fn needed(&self) -> Option<Selector<Constrained>> {
        let (selector, _) = self.needed.get()?.next(true, false)?;
        Some(selector)
    }
}

/// What evaluation keeps between queries, the outputs of cached formulas
/// above all, is held by the environment the query runs in.
impl Holds for QueryEnv<'_> {
    fn held(&self, key: &str) -> Option<Held> {
        self.env.held(key)
    }

    fn hold(&self, key: String, handle: Held) {
        self.env.hold(key, handle)
    }

    fn held_or(&self, key: &str, make: &dyn Fn() -> Held) -> Held {
        self.env.held_or(key, make)
    }
}

/// What a query env reads beside its lines: the memory layers, the names
/// of the lines a stack names, and the stack's channels. Shared by the
/// env's clones.
struct SessionLayers {
    memories: Vec<(Entity, Ephemeral)>,
    names: Vec<Option<Entity>>,
    channels: Vec<Entity>,
    /// See [`Composite::session`].
    session: Option<Ephemeral>,
    /// See [`Composite::unshared`].
    unshared: Vec<(Entity, Ephemeral)>,
    /// See [`Composite::earlier`].
    earlier: Before,
}

/// The format [`Manifest`]s of the trees a [`QueryEnv`] reads, and the
/// tombstone sets keyed under them.
///
/// A line's rows are keyed under its tree's manifest. Overlay facts and
/// retracts are keyed under the lines' manifest too, so they order and
/// match exactly as the trees' own rows do. Lines written under different
/// manifests are still read together rather than refused: each line's rows
/// are filtered with tombstones keyed under its own manifest, and the merge
/// derives every row's key from its fields under the manifest of the newest
/// value encoding among them ([`MergeKeys::Fields`]), with each run of a
/// line under another manifest put in its order ([`Format::aligned`]): a
/// slower path that keeps retracts, dedup and which copy of a claim is
/// newest exact across formats, whichever line comes first.
struct Format {
    /// The first line's manifest, which what a read demands is recorded
    /// under: the primary is the line whose moves are held against it.
    manifest: Manifest,
    /// The manifest overlay rows and merge keys are taken under: the lines'
    /// shared manifest, or when they differ that of the first line in the
    /// newest value encoding among them.
    merged: Manifest,
    /// How the merge keys rows: off stored bytes when every line shares
    /// one manifest, from fields when they do not.
    keys: MergeKeys,
    /// Per line, in line order: its manifest and the tombstone sets its
    /// streams are filtered with.
    lines: Vec<LineFormat>,
    /// Per memory layer, in the order [`QueryEnv::memories`] gives them:
    /// every fact the per-query changes retract, and the staged layers
    /// bound for that memory layer, keyed under `merged`. What the
    /// layer's stream is filtered with. Empty when nothing is hidden in
    /// any memory layer, so a read that hides nothing there allocates
    /// nothing for it.
    memories: Vec<Hidden>,
}

impl Format {
    /// `rows`, read from `line` or its overlay in `order`, as the merge
    /// takes them: as they are where the line's tree orders values as the
    /// merge does, and otherwise with each run put in its order
    /// ([`runs_in_order`]).
    ///
    /// A descending read takes them as they are in any case. It is a read
    /// of a collection's greatest keys, which looks at no value and at no
    /// version, and its lines are read a leaf at a time: to hold a long
    /// cell there would wait once for each of its leaves.
    fn aligned<'a>(&self, rows: FactStream<'a>, line: &LineFormat, order: Order) -> FactStream<'a> {
        if order == Order::Descending || order_alike(&line.manifest, &self.merged) {
            return rows;
        }
        runs_in_order(rows, &line.manifest, self.merged.clone())
    }
}

/// One line's manifest and the tombstone sets its streams are filtered
/// with before the merge, keyed under that manifest.
struct LineFormat {
    /// The manifest of the line's tree.
    manifest: Manifest,
    /// Every fact the per-query changes retract, and the staged layers
    /// bound for this line retract: a staged retraction hides a row only
    /// in the layer it was staged for, as its commit removes it from
    /// that layer alone. The line's session overlay stream is filtered
    /// against these so a staged retract suppresses a session fact: the
    /// publish retracts what the primary's writes retract from the
    /// primary's overlay too.
    staged: Hidden,
    /// `staged` and the line's session tombstones. The line's tree
    /// stream is filtered against these, so a read sees the tree as the
    /// commit will leave it.
    tombstones: Hidden,
}

impl<'a> QueryEnv<'a> {
    /// A runtime env over `sources` alone (see [`layered`](Self::layered)):
    /// what the tests build directly.
    #[cfg(test)]
    pub(crate) fn new(sources: Vec<Source>, overlay: Ephemeral, env: &'a Erased<'a>) -> Self {
        Self::layered(sources, None, overlay, env, Report::default(), false)
    }

    /// Build a runtime env from already-resolved parts: the lines to
    /// read, what is read beside them (`None` for a read of branches
    /// alone), the per-query overlay (caller changes + injected
    /// metadata), and the underlying capability env, in place. The
    /// tombstones are lifted on first read, once the lines' format is
    /// known: the per-query retracts, keyed under each line's manifest.
    ///
    /// `Branch::query`, `Snapshot::query`, and the transaction-query
    /// paths all construct through here so there is exactly one query
    /// env — a transaction query is just a single-line `QueryEnv`.
    /// Deductive-rule resolution is built in (a durable layer per line,
    /// its session overlay, and the per-query overlay as a transient
    /// layer), so the paths can never diverge on it.
    ///
    /// Every line arrives pinned to the revision it stood at when its
    /// [`Source`] was made, which is the only form a line can arrive in:
    /// one query performs many selects, and each must read the tree the
    /// query began with, not whatever a commit through another handle of
    /// the branch has moved the head to since (dialog-db/dialog-db#757).
    /// A line's session overlay is not pinned: it is read live, as every
    /// read of the branch reads it.
    fn layered(
        sources: Vec<Source>,
        layered: Option<Arc<SessionLayers>>,
        overlay: Ephemeral,
        env: &'a Erased<'a>,
        shared: Report,
        reporting: bool,
    ) -> Self {
        let own = sources.is_empty().then(Arc::default);
        Self {
            sources,
            layered,
            overlay,
            layers: Vec::new(),
            format: Arc::new(OnceCell::new()),
            demand: None,
            reporting,
            shared,
            fixpoint: None,
            only: None,
            ahead: Arc::default(),
            memo: Memo::default(),
            own,
            plans: None,
            verdict: None,
            judged: None,
            ages: None,
            env,
        }
    }

    /// This environment reading each claim `ages` names at the age it says.
    pub(crate) fn dating(mut self, ages: Arc<Ages>) -> Self {
        self.ages = Some(ages);
        self
    }

    /// This environment keeping the rule sets it assembles in `kept`,
    /// and served the ones kept there, where it reads no line: a line
    /// keeps them in its own cache.
    fn keeping(mut self, kept: Option<KeptRules>) -> Self {
        if let Some(kept) = kept
            && self.sources.is_empty()
        {
            self.own = Some(Arc::new(OnceLock::from(kept.rules)));
            self.plans = Some(kept.plans);
        }
        self
    }

    /// A runtime env over `composite`: its lines and its memory layers
    /// (see [`layered`](Self::layered)).
    pub(crate) fn over(composite: Composite, overlay: Ephemeral, env: &'a Erased<'a>) -> Self {
        Self::composed(composite, overlay, env, Report::default(), false)
    }

    /// A runtime env over `composite` (see [`over`](Self::over)) that
    /// reports what its query leaves out into `report`, as it is found.
    /// The env keeps its own reads in `report`'s cell, so reporting costs
    /// the query no allocation.
    pub(crate) fn reporting(
        composite: Composite,
        overlay: Ephemeral,
        env: &'a Erased<'a>,
        report: Report,
    ) -> Self {
        Self::composed(composite, overlay, env, report, true)
    }

    fn composed(
        composite: Composite,
        overlay: Ephemeral,
        env: &'a Erased<'a>,
        shared: Report,
        reporting: bool,
    ) -> Self {
        let Composite {
            sources,
            memories,
            names,
            channels,
            session,
            unshared,
            earlier,
        } = composite;
        let layered = (!(memories.is_empty()
            && names.is_empty()
            && channels.is_empty()
            && earlier.is_none()
            && session.is_none()))
        .then(|| {
            Arc::new(SessionLayers {
                memories,
                names,
                channels,
                session,
                unshared,
                earlier,
            })
        });
        Self::layered(sources, layered, overlay, env, shared, reporting)
    }

    /// Whether any line can fetch what it lacks.
    pub(crate) fn fetches(&self) -> bool {
        *self.ahead.fetches.get_or_init(|| {
            let routes = self.routes();
            self.sources
                .iter()
                .any(|source| routes.fetches(source.as_view().subject().did()))
        })
    }

    /// The routes the lines fetch what they lack from.
    pub(crate) fn routes(&self) -> crate::Routes {
        crate::Routes::of(self.env)
    }

    /// Every row of `rows`, an evaluation over this environment, driving
    /// what it asks for ahead ([`drive`](Self::drive)).
    pub(crate) async fn collect<S>(&self, rows: S) -> Result<Vec<Match>, EvaluationError>
    where
        S: Selection,
    {
        self.drive(rows.try_collect()).await
    }

    /// What `reading` answers, which evaluates over this environment, driving
    /// what it asks for ahead ([`Driven`]) where this environment is
    /// [driving](Self::driving) and a line can fetch what it lacks. What is
    /// asked for ahead outside of this is fetched by nobody: the evaluation
    /// then waits for each lookup after the other.
    pub(crate) async fn drive<F: Future>(&self, reading: F) -> F::Output {
        let ambient = self.ahead.ambient.get().filter(|_| self.fetches());
        let Some(ambient) = ambient.cloned() else {
            return reading.await;
        };
        let sources = self.sources.clone();
        let reading = pin!(stream::once(reading));
        let mut driven = Driven::new(reading, sources, self.env, ambient, self.ahead());
        driven.next().await.expect("a future answers once")
    }

    /// This environment, whose rows are driven beside the hints of
    /// `ambient`, the env's own queue: see [`collect`](Self::collect).
    pub(crate) fn driving(self, ambient: Arc<PreloadQueue>) -> Self {
        self.ahead.drive(ambient);
        self
    }

    /// This environment, for a part of a poll that began when `ambient`, the
    /// env's own queue, had fetched `began` blocks.
    pub(crate) fn within_poll(self, ambient: Arc<PreloadQueue>, began: u64) -> Self {
        let _ = self.ahead.poll.set((ambient, began));
        self
    }

    /// What the query asks for ahead of reading it.
    pub(crate) fn ahead(&self) -> Arc<Ahead> {
        self.ahead.clone()
    }

    /// The memory layers read beside the lines, live, each by its name.
    /// Their rows stand where a line's session overlay's do, and their
    /// tombstones hide facts in every line.
    fn memories(&self) -> &[(Entity, Ephemeral)] {
        self.layered
            .as_deref()
            .map_or(&[], |layered| &layered.memories)
    }

    /// The name a row of each line binds its `in` to, by index, where the
    /// composite named one: a durable layer's (see [`Composite::names`]).
    fn names(&self) -> &[Option<Entity>] {
        self.layered
            .as_deref()
            .map_or(&[], |layered| &layered.names)
    }

    /// The stored rules as they stood before what arrived (see
    /// [`Composite::earlier`]).
    pub(crate) fn earlier(&self) -> Before {
        self.layered.as_deref()?.earlier.clone()
    }

    /// The channels of the stack read through (see [`Composite::channels`]).
    fn channels(&self) -> &[Entity] {
        self.layered
            .as_deref()
            .map_or(&[], |layered| &layered.channels)
    }

    /// Whether `layer` is a channel here: the loopback,
    /// [`channel:`](crate::CHANNEL), or `channel:<name>`, read through a
    /// stack. A channel is one by its name, whether or not the stack read
    /// through holds it yet. A line read alone holds no channel but the
    /// loopback, so a write into `channel:<name>` there is a write into a
    /// layer it does not hold, and is refused as one.
    pub(crate) fn is_channel(&self, layer: &Entity) -> bool {
        self.layered.is_some() && is_channel(layer)
    }

    /// The staged layers rules are read from: every one but a channel's,
    /// whose rows live one tick and never contribute a rule.
    fn rule_layers(&self) -> impl Iterator<Item = &Staged> {
        self.layers
            .iter()
            .filter(|layer| !layer.layer().is_some_and(is_channel))
    }

    /// Whether a stack's own layer is read here, as a memory layer named
    /// [`session:`](crate::SESSION): then that is what `session:` is, and
    /// the primary's session overlay is read as a part of the primary.
    fn holds_own_layer(&self) -> bool {
        self.memories()
            .iter()
            .any(|(layer, _)| *layer == session_layer())
    }

    /// The session overlay of the line at `index`: the first line's as
    /// the writes read with it leave it, when they share it (see
    /// [`Composite::session`]), else the line's own, live.
    fn line_overlay(&self, index: usize) -> &Ephemeral {
        let session = self
            .layered
            .as_deref()
            .and_then(|layered| layered.session.as_ref());
        match session {
            Some(session) if index == 0 => session,
            _ => self.sources[index].overlay(),
        }
    }

    /// The name a row of the line at `index` binds its `in` to: the
    /// primary is [`memory:`](crate::MEMORY); a durable layer of a
    /// session is named as it is declared, `memory:<name>`; another line
    /// is named by its subject.
    fn line_layer(&self, index: usize) -> Entity {
        if index == 0 {
            return memory_layer();
        }
        match self.names().get(index) {
            Some(Some(layer)) => layer.clone(),
            _ => self.sources[index].as_view().subject().did().this(),
        }
    }

    /// Whether a scan of `input` reads the line at `index`: every line, unless
    /// it names one layer.
    fn reads_line(&self, input: &Selector<Constrained>, index: usize) -> bool {
        input
            .layer()
            .is_none_or(|layer| *layer == self.line_layer(index))
    }

    /// Whether `layer`'s writes are bound for the line at `index`: the
    /// primary's writes, which name no layer, for the first line, and a
    /// share for the line its layer names. A staged retraction hides a
    /// row only in the layer it was staged for, since its commit
    /// removes the fact from that layer alone: the primary's from the
    /// primary's tree, a durable layer's from that layer's.
    fn binds_line(&self, layer: &Staged, index: usize) -> bool {
        match layer.layer() {
            None => index == 0,
            Some(layer) if *layer == memory_layer() => index == 0,
            Some(layer) => {
                index > 0
                    && match self.names().get(index) {
                        Some(Some(name)) => name == layer,
                        _ => self.sources[index].as_view().subject().did().this() == *layer,
                    }
            }
        }
    }

    /// The name a row of the line at `index`'s session overlay binds its
    /// `in` to: the primary's is [`session:`](crate::SESSION), but
    /// through a stack, whose own layer is `session:`, it is a part of
    /// the primary, [`memory:`](crate::MEMORY); another line's is read as
    /// the line's own.
    fn overlay_layer(&self, index: usize) -> Entity {
        if index == 0 && !self.holds_own_layer() {
            session_layer()
        } else if index == 0 {
            memory_layer()
        } else {
            self.line_layer(index)
        }
    }

    /// Read `layers` above the lines too: a transaction's writes, held
    /// so reading them costs a range read however many there are.
    pub(crate) fn with_layers(mut self, layers: Vec<Staged>) -> Self {
        self.layers = layers;
        self.judged = None;
        self
    }

    /// This environment keeping which rules a recursion does not end with,
    /// once it found them, for every read of it. The branch keeps that for a
    /// read of what it stores, and nothing does beside staged writes: a commit
    /// that settles many cells would find it for each, a second or more every
    /// time.
    ///
    /// For an environment of one step of a commit: what is found stands for all
    /// that step reads.
    pub(crate) fn keeping_judged(mut self) -> Self {
        self.judged = Some(Judgements::default());
        self
    }

    /// This environment reading `rules` as the only rules filed under the
    /// `derives` key `on`. Every other key reads all of its own.
    pub(crate) fn only(&self, on: &Entity, rules: &[Entity]) -> Self {
        let mut rules = rules.to_vec();
        rules.sort();
        let mut only = self.clone();
        only.only = Some(Arc::new((on.clone(), rules)));
        // What this read leaves out is no report of the one beside it.
        only.reporting = false;
        only.shared = Report::default();
        only.judged = None;
        only
    }

    /// This environment as a verdict on the rules `written`, a commit's
    /// staged in its layers, reads it. Of those only the first `taken`, by
    /// identity, are read, so that one environment is the rules in force
    /// before them, after them, and after some of them. What a commit's
    /// staged writes withdraw is read in none, but for a rule they write
    /// again, which they leave as it was.
    ///
    /// A verdict is on which rules read which relation under which type,
    /// and evaluates none of them: a rule that does not resolve reads
    /// nothing, here as in a query of anything else, and stops no commit.
    fn judging(mut self, written: &Written, taken: usize) -> Self {
        self.verdict = Some(Arc::new(Verdict {
            judged: Some(Judged {
                written: written.clone(),
                taken,
            }),
            unheld: self
                .verdict
                .as_ref()
                .map(|verdict| verdict.unheld.clone())
                .unwrap_or_default(),
            derived: self
                .verdict
                .as_ref()
                .and_then(|verdict| verdict.derived.clone()),
        }));
        self
    }

    /// The rules this environment [judges](Self::judging), if it does.
    fn verdict_on(&self) -> Option<&Judged> {
        self.verdict.as_ref()?.judged.as_ref()
    }

    /// Whether this environment reads `rule`, held where a commit's is.
    fn admits(&self, rule: &Resolved) -> bool {
        let Some(judged) = self.verdict_on() else {
            return true;
        };
        judged
            .position(&resolved_identity(rule))
            .is_none_or(|position| position < judged.taken)
    }

    /// Whether a staged layer `bound` names withdraws `rule` in the commit
    /// this environment [judges](Self::judging).
    fn withdraws(&self, rule: &Resolved, bound: &dyn Fn(&Staged) -> bool) -> bool {
        let Some(judged) = self.verdict_on() else {
            return false;
        };
        let entity = &resolved_identity(rule);
        self.layers.iter().any(|layer| {
            (layer.retracts(&source_attr(), entity) || layer.retracts(&derives_attr(), entity))
                && bound(layer)
        }) && judged.position(entity).is_none()
    }

    /// This env reading `layers` in place of the ones it holds: over the
    /// same lines and metadata, with nothing kept of what this one read
    /// (which its own layers decided).
    pub(crate) fn restaged(&self, layers: Vec<Staged>) -> Self {
        Self {
            sources: self.sources.clone(),
            layered: self.layered.clone(),
            overlay: self.overlay.clone(),
            layers,
            format: Arc::new(OnceCell::new()),
            demand: None,
            reporting: false,
            shared: Report::default(),
            fixpoint: None,
            only: None,
            ahead: self.ahead.clone(),
            memo: Memo::default(),
            own: self.sources.is_empty().then(Arc::default),
            plans: None,
            verdict: None,
            judged: None,
            ages: self.ages.clone(),
            env: self.env,
        }
    }

    /// This env over `composite` in place of its own lines and memory
    /// layers, reading `layers` (see [`restaged`](Self::restaged)).
    pub(crate) fn recomposed(&self, composite: Composite, layers: Vec<Staged>) -> Self {
        Self::over(composite, self.overlay.clone(), self.env).with_layers(layers)
    }

    /// The staged layers this env reads above its lines.
    pub(crate) fn staged(&self) -> &[Staged] {
        &self.layers
    }

    /// The staged layers holding writes bound for the primary: the
    /// transaction's own writes, its earlier rounds of induction among
    /// them, as opposed to a layer's share or the loopback.
    pub(crate) fn primary_writes(&self) -> impl Iterator<Item = &Staged> {
        self.layers.iter().filter(|layer| layer.layer().is_none())
    }

    /// What a read settlement observes of this environment: the lines'
    /// heads, then the revision of every overlay read with them (see
    /// [`overlays`](Self::overlays)).
    pub(crate) fn observation(&self) -> ReadObservation {
        ReadObservation {
            heads: self
                .sources
                .iter()
                .map(|source| source.revision().cloned())
                .collect(),
            overlays: self.overlays().map(Ephemeral::revision).collect(),
        }
    }

    /// Every overlay this environment reads: each line's session overlay,
    /// then the query's own. What names a read's layers names each of
    /// them by its revision, so none can be read without keying the
    /// caches built from it.
    fn overlays(&self) -> impl Iterator<Item = &Ephemeral> {
        (0..self.sources.len())
            .map(|index| self.line_overlay(index))
            .chain(self.memories().iter().map(|(_, memory)| memory))
            .chain(once(&self.overlay))
    }

    /// The values the first line's session overlay holds of the cell `the`
    /// of `of`, the one a read of it returns last.
    pub(crate) fn overlay_values(&self, the: &dialog_corpus::Relation, of: &Entity) -> Vec<Value> {
        let line = self.sources.first();
        line.map_or_else(Vec::new, |source| source.overlay().values(the, of))
    }

    /// The layers' choosing writes a read of `input` meets, each cell
    /// as the layer's [`ReadSettlement`] leaves it: the settlement the
    /// commit applies, kept per layer and observation and advanced only
    /// over the writes it has not settled.
    ///
    /// [`ReadSettlement`]: super::transaction::ReadSettlement
    async fn settle_within(
        &self,
        input: &Selector<Constrained>,
    ) -> Result<Vec<(usize, Vec<CellSettlement>)>, DialogCorpusError> {
        let layers = self.layers();
        let mut settled: Vec<(usize, Vec<CellSettlement>)> = Vec::new();
        let mut observed: Option<ReadObservation> = None;
        for (index, layer) in layers.iter().enumerate() {
            if !layer.has_successions() {
                continue;
            }
            let cells = layer.electing_cells_within(input);
            if cells.is_empty() {
                continue;
            }
            let observed = observed.get_or_insert_with(|| self.observation());
            let failed = |error: CommitError| DialogCorpusError::Storage(error.to_string());
            let mut settlement = layer
                .take_settlement(observed)
                .unwrap_or_else(|| super::transaction::ReadSettlement::new(self.pending_edition()));
            // A settlement that failed partway is not kept: the next
            // read starts it again. It reads the layers as the commit
            // settles the writes against them, before the transaction's
            // shares land: each memory layer as it was before its share,
            // and the first line's session overlay live.
            let unshared = self
                .layered
                .as_deref()
                .map_or(&[][..], |layered| &layered.unshared);
            let composite = Composite {
                sources: self.sources.clone(),
                memories: self
                    .memories()
                    .iter()
                    .map(|(layer, memory)| {
                        let before = unshared.iter().find(|(held, _)| held == layer);
                        (
                            layer.clone(),
                            before.map_or(memory, |(_, before)| before).clone(),
                        )
                    })
                    .collect(),
                names: self.names().to_vec(),
                channels: self.channels().to_vec(),
                session: None,
                unshared: Vec::new(),
                earlier: self.earlier(),
            };
            Box::pin(settlement.advance(&composite, &self.overlay, layer, None, self.env))
                .await
                .map_err(failed)?;
            let settlements: Vec<CellSettlement> = cells
                .iter()
                .filter_map(|cell| settlement.settlement_of(cell, layer))
                .collect();
            layer.put_settlement(observed, settlement);
            settled.push((index, settlements));
        }
        Ok(settled)
    }

    /// The edition a commit on this environment's line would mint: what
    /// a write the line has not committed yet stands at.
    pub(crate) fn pending_edition(&self) -> Edition {
        self.sources
            .first()
            .and_then(|source| source.revision())
            .map(|revision| revision.edition.successor())
            .unwrap_or(Edition::GENESIS)
    }

    /// Record every selector this environment executes into
    /// `demand`. Used by subscriptions to capture the evaluation's
    /// demand cover.
    pub(crate) fn with_demand(mut self, demand: crate::Demand) -> Self {
        self.demand = Some(demand);
        self
    }

    /// Report `entry`, something the query left out, if this environment
    /// reports: a read that skips something says so here, as it skips.
    pub(crate) fn record(&self, entry: Entry) {
        if self.reporting {
            self.shared.record(entry);
        }
    }

    /// Report `skipped`, the rules a concept's rule set left out. A rule
    /// set, and what it leaves out, is kept under the rule facts of its
    /// layers, which hold no source map: a variable a reason names is
    /// kept as stored, and said as written here, from the maps this query
    /// reads, whether the rule set was kept or is new. What was said is
    /// kept beside it with all it was read from ([`LeftOut`]), so the
    /// maps are read once for every query over the same, and what those
    /// reads demanded is recorded again with it.
    ///
    /// The rows of the query need no name, so a name that could not be
    /// read fails nothing: the rule is reported in its stored names with
    /// an [`Entry::NamesUnread`] beside it, nothing is kept, and the next
    /// query, or the next evaluation of a poll, reads it again. A
    /// subscription holds the two until something it demands changes, and
    /// the names said by a poll that re-derives what changed beside them:
    /// a report already given is not taken back.
    async fn report_skipped(&self, skipped: &LeftOut) {
        if !self.reporting {
            return;
        }
        // Noted before anything is read: an overlay is read live, and one
        // written and restored while the names are read holds afterwards
        // what it held, at a later revision.
        let revisions = || -> Vec<_> { self.overlays().map(Ephemeral::revision).collect() };
        let began = revisions();
        let over = self.said_over(skipped.entries());
        let said = match skipped.said(&over) {
            Some(said) => said,
            None => {
                let demand = crate::Demand::new();
                let reading = self.clone().with_demand(demand.clone());
                let mut entries = Vec::with_capacity(skipped.entries().len());
                let mut read = true;
                for entry in skipped.entries() {
                    read &= reading.said_entry(entry, &mut entries).await;
                }
                let said = Said {
                    entries: entries.into(),
                    demand: RuleDemand::decided(&demand),
                };
                // Kept only where every overlay stood still meanwhile.
                if read && revisions() == began {
                    skipped.keep(over, said.clone());
                }
                said
            }
        };
        if let Some(demand) = &self.demand {
            said.demand.record(demand);
        }
        for entry in said.entries.iter() {
            self.record(entry.clone());
        }
    }

    /// Say `entry` in written names into `entries`, and whether they
    /// could be read.
    async fn said_entry(&self, entry: &Entry, entries: &mut Vec<Entry>) -> bool {
        let Entry::RuleSkipped {
            rule,
            concludes,
            reason,
        } = entry
        else {
            entries.push(entry.clone());
            return true;
        };
        let said = self.said_boxed(rule, reason.clone()).await;
        let (reason, unread) = match said {
            Ok(said) => (said, None),
            Err(error) => (reason.clone(), Some(error.to_string())),
        };
        entries.push(Entry::RuleSkipped {
            rule: rule.clone(),
            concludes: concludes.clone(),
            reason,
        });
        let read = unread.is_none();
        entries.extend(unread.map(|error| Entry::NamesUnread {
            rule: rule.clone(),
            error,
        }));
        read
    }

    /// What this query says `entries` over: the lines' trees, and every
    /// body and map of a rule whose refusal names a variable that is held
    /// in no tree. Reads memory only.
    fn said_over(&self, entries: &[Entry]) -> SaidOver {
        let lines = self.sources.iter().enumerate().map(|(index, source)| {
            let name = self.names().get(index).cloned().flatten();
            (name, source.as_view().root())
        });
        let mut held = Vec::new();
        for entry in entries {
            let Entry::RuleSkipped { rule, reason, .. } = entry else {
                continue;
            };
            if reason.stored_variable().is_none() {
                continue;
            }
            for selector in [source_selector(rule), source::maps_of(rule)] {
                for overlay in self.overlays() {
                    let own = ptr::eq(overlay, &self.overlay);
                    let facts = overlay.scan(&selector);
                    held.extend(facts.into_iter().map(|fact| (own, fact)));
                }
                for layer in self.rule_layers() {
                    let facts = layer.scan(&selector);
                    held.extend(facts.into_iter().map(|fact| (false, fact)));
                }
            }
        }
        SaidOver {
            lines: lines.collect(),
            held,
        }
    }

    /// Attach a subscription's retained fixpoint for `concept`:
    /// when that concept's rules resolve recursive, evaluation
    /// continues the retained answer table instead of recomputing.
    pub(crate) fn with_fixpoint(mut self, concept: Entity, continuation: Continuation) -> Self {
        self.fixpoint = Some((concept, continuation));
        self
    }

    /// Record a selector's demanded range under `manifest`, when
    /// recording is on. Through a stack, what the layer the read names
    /// stands for, or with none every layer, decided what it reads: a
    /// recording read holds that too, a name that stands for no layer
    /// among them.
    #[inline(always)]
    fn record_demand(&self, selector: &Selector<Constrained>, manifest: &Manifest) {
        if let Some(demand) = &self.demand {
            demand.record(selector, manifest);
            if self.holds_own_layer() {
                demand.record_layer(selector.layer(), manifest);
            }
        }
    }

    /// Record that a read reads the line at `index`: a durable layer of a
    /// stack is read at the tree the primary's pointer facts of it name,
    /// so those facts decided what the read reads, and a recording read
    /// holds them.
    #[inline(always)]
    fn record_line(&self, index: usize, manifest: &Manifest) {
        if let Some(demand) = &self.demand
            && let Some(Some(durable)) = self.names().get(index)
        {
            demand.record_pointer(index, durable, manifest);
        }
    }

    /// Note a rule-discovery read: recorded as rule demand when
    /// recording is on, and kept so a rule set assembled from it can
    /// replay it for a later subscription.
    ///
    /// Every rule read names a rule attribute: a rule set is keyed by the
    /// rule facts of its layers ([`RuleKey`]), so a read of any other
    /// attribute would let a write the key does not see change the set.
    /// Test builds check it.
    fn read_rules(&self, selector: &Selector<Constrained>, manifest: &Manifest) {
        #[cfg(test)]
        assert!(
            selector.attribute().is_some_and(is_rule_attribute),
            "a rule read outside the rule attributes: {selector:?}"
        );
        if let Some(demand) = &self.demand {
            demand.record_rules(selector, manifest);
        }
        self.shared
            .reads()
            .push((selector.clone(), manifest.clone()));
    }
}

impl QueryEnv<'_> {
    /// The layers a read merges above the lines: the writes as held,
    /// settled cell by cell as a read meets them
    /// ([`settle_within`](Self::settle_within)).
    fn layers(&self) -> &Vec<Staged> {
        &self.layers
    }

    /// The lines' formats and the tombstones keyed under them, resolved
    /// from the lines' tree roots on first use (see [`Format`]).
    async fn format(&self) -> Result<&Format, DialogCorpusError> {
        self.format
            .get_or_try_init(|| async {
                let layers = self.layers();
                let mut lines = Vec::with_capacity(self.sources.len());
                for source in &self.sources {
                    lines.push(line_manifest(&source.as_view(), self.env).await?);
                }
                // With no line there is no tree, and the overlay is read
                // as a new tree would order it.
                let manifest = lines.first().cloned().unwrap_or_default();
                let merged = newest_format(&lines).cloned().unwrap_or_default();
                let keys = if lines.iter().all(|line| *line == manifest) {
                    MergeKeys::Stored
                } else {
                    MergeKeys::Fields
                };
                let lines = self
                    .sources
                    .iter()
                    .zip(lines)
                    .enumerate()
                    .map(|(index, (_, line))| {
                        let changes = self.overlay.tombstones(&line);
                        // Every set is shared, never merged, so this costs
                        // nothing per query however much the layers or the
                        // session hold.
                        let mut staged = Hidden::default().facts(changes);
                        for layer in layers {
                            if self.binds_line(layer, index) {
                                staged = staged.facts(layer.tombstones(&line));
                            }
                        }
                        let mut tombstones = staged
                            .clone()
                            .facts(self.line_overlay(index).tombstones(&line));
                        for (_, memory) in self.memories() {
                            tombstones = tombstones.facts(memory.tombstones(&line));
                        }
                        LineFormat {
                            manifest: line,
                            staged,
                            tombstones,
                        }
                    })
                    .collect();
                // Only a memory layer's stream is filtered with these, so a
                // read with none skips them, and one that hides nothing in
                // any keeps none.
                let mut memories: Vec<Hidden> = Vec::new();
                if !self.memories().is_empty() {
                    let changes = self.overlay.tombstones(&merged);
                    for (index, (name, _)) in self.memories().iter().enumerate() {
                        let mut hidden = Hidden::default().facts(changes.clone());
                        for layer in layers {
                            if layer.layer() == Some(name) {
                                hidden = hidden.facts(layer.tombstones(&merged));
                            }
                        }
                        if hidden.is_empty() {
                            continue;
                        }
                        if memories.is_empty() {
                            memories.resize_with(self.memories().len(), Hidden::default);
                        }
                        memories[index] = hidden;
                    }
                }
                Ok(Format {
                    manifest,
                    merged,
                    keys,
                    lines,
                    memories,
                })
            })
            .await
    }
}

/// The rules a commit writes, or a caller lays over a read, each once, by
/// identity.
#[derive(Clone)]
struct Written(Arc<[DeductiveRule]>);

impl Written {
    fn from_iter(rules: impl IntoIterator<Item = DeductiveRule>) -> Self {
        let rules: BTreeMap<Entity, DeductiveRule> =
            rules.into_iter().map(|rule| (rule.this(), rule)).collect();
        Written(rules.into_values().collect())
    }
}

/// Whether a [`QueryEnv`] met something this replica neither holds nor
/// could fetch now, reading rules (see [`QueryEnv::noting_unheld`]).
#[derive(Default)]
pub(crate) struct Unreached(Arc<AtomicBool>);

impl Unreached {
    /// What was `read`, or `None` where it failed for want of something
    /// not held here. Any other failure is the read's own.
    pub(crate) fn pass<T>(
        &self,
        read: Result<T, EvaluationError>,
    ) -> Result<Option<T>, EvaluationError> {
        match read {
            Ok(found) => Ok(Some(found)),
            Err(_) if self.0.load(AtomicOrdering::Relaxed) => Ok(None),
            Err(error) => Err(error),
        }
    }
}

/// What a [`QueryEnv`] reads rules by for a verdict on some of them.
struct Verdict {
    judged: Option<Judged>,
    /// Set when a read of rules met something this replica neither holds
    /// nor could fetch.
    unheld: Arc<AtomicBool>,
    /// The relations rules derive, of those the verdict asks about, where
    /// they were found already ([`QueryEnv::deriving`]).
    derived: Option<Arc<HashSet<String>>>,
}

/// The rules a [`QueryEnv`] judges, and how many of them it reads (see
/// [`QueryEnv::judging`]).
struct Judged {
    written: Written,
    taken: usize,
}

impl Judged {
    /// The place of `rule` among the rules judged, where it is one.
    fn position(&self, rule: &Entity) -> Option<usize> {
        self.written
            .0
            .binary_search_by(|known| known.this().cmp(rule))
            .ok()
    }
}

/// The identity a rule the layers hold is stored under.
fn resolved_identity(rule: &Resolved) -> Entity {
    match rule {
        Ok((rule, _)) => rule.this(),
        Err((entity, _)) => entity.clone(),
    }
}

impl Clone for QueryEnv<'_> {
    fn clone(&self) -> Self {
        Self {
            sources: self.sources.clone(),
            layered: self.layered.clone(),
            overlay: self.overlay.clone(),
            layers: self.layers.clone(),
            format: self.format.clone(),
            demand: self.demand.clone(),
            verdict: self.verdict.clone(),
            reporting: self.reporting,
            shared: self.shared.clone(),
            fixpoint: self.fixpoint.clone(),
            only: self.only.clone(),
            ahead: self.ahead.clone(),
            memo: Memo::default(),
            judged: self.judged.clone(),
            ages: self.ages.clone(),
            own: self.own.clone(),
            plans: self.plans.clone(),
            env: self.env,
        }
    }
}

/// Whether `descriptor` reads the relation a query concludes its answer in,
/// `(query (deduce FACT) premise…)`.
fn concludes_a_query(descriptor: &ConceptDescriptor) -> bool {
    descriptor.attribute_field().is_some_and(|(_, field)| {
        matches!(field.the(), The::Relation(the) if is_queried(the.as_str()))
    })
}

/// Execute a select against a single line, transparently routing through
/// a branch's remote upstream when configured. Extracted as a freestanding
/// helper so every line in a [`QueryEnv`] shares the exact same read path
/// (a transaction query is itself a single-line `QueryEnv`).
///
/// The line is only borrowed while the scan is set up: the returned
/// stream borrows nothing but the env. The setup runs here rather than
/// inside the stream so the stream boxed per scan holds only the scan,
/// not the setup's futures alongside it (together they came to 16 KiB,
/// allocated and copied for every scan a query ran), and the scan is
/// built in its box ([`Select::execute_boxed`](crate::Select)).
pub(crate) async fn select_from_source<'a>(
    source: &Source,
    env: &'a Erased<'a>,
    input: Selector<Constrained>,
) -> Result<FactStream<'a>, DialogCorpusError> {
    let select = crate::Select::from_view(source.as_view(), input);
    // Concurrent reads of one digest share fetch-and-hydrate through
    // the env's own `Load` (see `crate::load_or_hydrate`), with every
    // other evaluation in the process.
    let reads: &dyn TreeEnv = env;
    Ok(select.execute_boxed(reads).await?)
}

/// What `read` answers of each of `sources`, handed its place among them, in
/// their order, read together: a stack of cold lines waits for the slowest
/// and not for each in turn. A line alone is read in place.
async fn of_each<'a, T, F>(sources: &'a [Source], read: impl Fn(usize, &'a Source) -> F) -> Vec<T>
where
    F: Future<Output = T>,
{
    match sources {
        [only] => vec![read(0, only).await],
        lines => {
            let lines = lines.iter().enumerate();
            join_all(lines.map(|(line, source)| read(line, source))).await
        }
    }
}

/// The direction a read walks its lines in: forward, as a query reads,
/// or in reverse, as a read of the greatest keys does. A type, so that
/// [`QueryEnv::select_ordered`] has an instance for each direction, and
/// the forward one holds no reverse code.
trait Walk: 'static {
    /// The order of the rows the read yields.
    const ORDER: Order;
    /// The rows of the line `source` that `input` selects, in this
    /// direction.
    fn line<'a, 's>(
        source: &'s Source,
        env: &'a Erased<'a>,
        input: Selector<Constrained>,
    ) -> impl Future<Output = Result<FactStream<'a>, DialogCorpusError>> + ConditionalSend + 's
    where
        'a: 's;
}

/// A read's lines, walked forward: [`select_from_source`].
struct Forward;

impl Walk for Forward {
    const ORDER: Order = Order::Ascending;

    fn line<'a, 's>(
        source: &'s Source,
        env: &'a Erased<'a>,
        input: Selector<Constrained>,
    ) -> impl Future<Output = Result<FactStream<'a>, DialogCorpusError>> + ConditionalSend + 's
    where
        'a: 's,
    {
        select_from_source(source, env, input)
    }
}

/// A read's lines, walked in reverse, for a read made in the environment
/// `Env`. Generic over `Env`, which takes no other part, so that the
/// reverse scan compiles where a reverse read is made: never in this
/// crate beside the forward scan, which compiles here for every query.
/// Compiled beside it, the reverse scan changed how the forward scan was
/// inlined, and a forward query over a number range ran three to four
/// percent more instructions.
struct Backward<Env: ?Sized>(PhantomData<fn(&Env)>);

impl<Env: ?Sized + 'static> Walk for Backward<Env> {
    const ORDER: Order = Order::Descending;

    #[allow(clippy::manual_async_fn)]
    fn line<'a, 's>(
        source: &'s Source,
        env: &'a Erased<'a>,
        input: Selector<Constrained>,
    ) -> impl Future<Output = Result<FactStream<'a>, DialogCorpusError>> + ConditionalSend + 's
    where
        'a: 's,
    {
        async move {
            let select = crate::Select::from_view(source.as_view(), input);
            let reads: &dyn TreeEnv = env;
            Ok(select.execute_reverse_boxed(reads).await?)
        }
    }
}

/// `rows`, which run in key order, in `order`: as they are, or gathered
/// and reversed. For the rows a read answers apart from the lines (the
/// quarantined, invalid and erroring rules), which are few.
async fn in_order<'a>(
    rows: FactStream<'a>,
    order: Order,
) -> Result<FactStream<'a>, DialogCorpusError> {
    match order {
        Order::Ascending => Ok(rows),
        Order::Descending => {
            let mut gathered: Vec<FactView> = rows.try_collect().await?;
            gathered.reverse();
            Ok(Box::pin(stream::iter(gathered.into_iter().map(Ok))))
        }
    }
}

// Deliberately implemented for the *same* lifetime on both sides
// (`QueryEnv<'a>: Provider<Select<'a>>`), never a decoupled pair
// (`impl<'a, 's> ... where 'a: 's`). Auto-trait (`Send`) checking of
// a future that holds `&query_env` across an `await` erases every
// region, so the obligation resurfaces higher-ranked: a single
// erased lifetime (`for<'0> QueryEnv<'0>: Provider<Select<'0>>`)
// is provable by this impl, while a decoupled pair
// (`for<'0, '1> QueryEnv<'0>: Provider<Select<'1>>`) hits rustc's
// #100013 limitation and the poll future stops being `Send` on
// native. `QueryEnv` is covariant in `'a`, so call sites shrink
// `&QueryEnv<'a>` to `&QueryEnv<'s>` implicitly — the strict impl
// is what forces region inference to unify the two into one
// variable.
//
// Written out, not through `#[dialog_capability::provider]`: the
// answer is the one future [`QueryEnv::select`] makes, and not a
// future awaiting or wrapping it. A scan is issued per row of a join,
// and a future awaited in another, or wrapped by one, is built apart
// and moved into it, its whole state copied, every time.
impl<'a> Provider<Select<'a>> for QueryEnv<'a> {
    fn execute(
        &self,
        input: Selector<Constrained>,
    ) -> Resume<'_, Result<FactStream<'a>, DialogCorpusError>> {
        if let Some(meter) = self.demand.as_ref().and_then(crate::Demand::meter) {
            let meter = Arc::clone(meter);
            return Resume::later(self.select::<Bare>(input).map(move |rows| {
                rows.map(|rows| -> FactStream<'a> { Box::pin(meter.over(rows)) })
            }));
        }
        Resume::later(self.select::<Bare>(input))
    }
}

// The same lifetime on both sides, and written out, as
// `Provider<Select<'a>>` above.
impl<'a> Provider<SelectIn<'a>> for QueryEnv<'a> {
    fn execute(
        &self,
        input: Selector<Constrained>,
    ) -> Resume<'_, Result<Layered<'a>, DialogCorpusError>> {
        if let Some(meter) = self.demand.as_ref().and_then(crate::Demand::meter) {
            let meter = Arc::clone(meter);
            return Resume::later(self.select::<Named>(input).map(move |read| {
                read.map(|read| Layered {
                    layers: read.layers,
                    rows: Box::pin(meter.over(read.rows)),
                })
            }));
        }
        Resume::later(self.select::<Named>(input))
    }
}

/// How [`QueryEnv::select`] answers: with the rows bare, or each with
/// its layer. A type, not a flag, so each provider's future is the
/// read's own, and a read that names no layer never holds the layers.
trait Answer<'a>: ConditionalSend + 'static {
    /// Whether each stream's layer is named, for the rows to carry.
    const NAMED: bool;
    /// What the read answers with.
    type Out: ConditionalSend;
    /// The answer, from the rows bare: every read when the layers are
    /// not named, and the quarantined rows, read apart, in any case.
    fn rows(rows: FactStream<'a>) -> Self::Out;
    /// The answer, from the streams with their layers.
    fn layered(reads: Reads<'a>) -> Self::Out;
}

/// The rows bare: a [`Select`].
struct Bare;

impl<'a> Answer<'a> for Bare {
    const NAMED: bool = false;
    type Out = FactStream<'a>;

    fn rows(rows: FactStream<'a>) -> Self::Out {
        rows
    }

    fn layered(reads: Reads<'a>) -> Self::Out {
        merge_grouped(reads.streams, reads.manifest, reads.keys, reads.order)
    }
}

/// Each row with its layer: a [`SelectIn`].
struct Named;

impl<'a> Answer<'a> for Named {
    const NAMED: bool = true;
    type Out = Layered<'a>;

    fn rows(rows: FactStream<'a>) -> Self::Out {
        Layered::primary(rows)
    }

    fn layered(reads: Reads<'a>) -> Self::Out {
        reads.layered()
    }
}

/// The streams a read that names its layers merges, in precedence
/// order (see [`QueryEnv::select`]), with the layer each is read from,
/// under the lines' format.
struct Reads<'a> {
    streams: Vec<FactStream<'a>>,
    layers: Vec<Entity>,
    manifest: Manifest,
    keys: MergeKeys,
    /// The order every stream runs in, and the merge takes.
    order: Order,
}

impl<'a> Reads<'a> {
    /// The streams merged, each row with the index of its layer among
    /// the layers read (see [`Layered`]).
    fn layered(self) -> Layered<'a> {
        let Reads {
            streams,
            layers,
            manifest,
            keys,
            order,
        } = self;
        // Each stream's layer, as the index of its first stream: what
        // the merge tells a claim of one layer from another's by, and
        // what a row carries.
        let mut named: Vec<Entity> = Vec::new();
        let stamps: Vec<LayerIndex> = layers
            .into_iter()
            .map(
                |layer| match named.iter().position(|known| *known == layer) {
                    Some(at) => at,
                    None => {
                        named.push(layer);
                        named.len() - 1
                    }
                },
            )
            .map(|at| LayerIndex::try_from(at).expect("a read has fewer layers than u16::MAX"))
            .collect();
        Layered {
            layers: named,
            rows: merge_grouped_in(streams, stamps, manifest, keys, order),
        }
    }
}

impl<'a> QueryEnv<'a> {
    /// A read of `input`: the quarantined rows read apart, or the
    /// streams the read merges, by precedence, newest standing first:
    /// the session overlays, the staged writes, the lines, and the
    /// per-query changes, which stand at no version. One fact can reach
    /// the merge from more than one stream (a value the line holds that
    /// the session overlay or a staged write holds too), and the merge
    /// keeps the first stream's row of such a fact. A read that binds
    /// each row's layer keeps the first within each layer.
    ///
    /// A read naming one layer (`in:` bound, [`Selector::layer`]) takes
    /// that layer's streams alone. Answered [`Named`], each stream comes
    /// with the layer it reads, for a read that binds each row's layer
    /// ([`SelectIn`]); answered [`Bare`], the read names no layer and
    /// pays nothing for one, per stream or per row.
    ///
    /// An `async move` block, not an `async fn`: the body of an `async
    /// fn` holds an argument it takes by value twice, as the argument
    /// and as the local it is moved into, and `input` is 304 bytes. The
    /// future is boxed per scan, a scan is issued per row of a join,
    /// and the block holds `input` once.
    /// The rows `selector` reads, in reverse: [`select_ordered`]
    /// (Self::select_ordered) with the greatest sort key first, the rows
    /// bare.
    ///
    /// `Env` is the environment of the read that asks for it, and takes no
    /// other part: being generic over it, the reverse read compiles where
    /// that read is made (see [`select_ordered`](Self::select_ordered)).
    ///
    /// Over lines of different formats, the values of one cell come in no
    /// order, and a claim two lines hold may come with its older version:
    /// it is for a read of the cells and not of what stands in them.
    pub(crate) fn select_reverse<Env: ?Sized + 'static>(
        &self,
        selector: Selector<Constrained>,
    ) -> impl Future<Output = Result<FactStream<'a>, DialogCorpusError>> + ConditionalSend + '_
    {
        self.select_ordered::<Bare, Backward<Env>>(selector)
    }

    #[allow(clippy::manual_async_fn)]
    fn select<A: Answer<'a>>(
        &self,
        input: Selector<Constrained>,
    ) -> impl Future<Output = Result<A::Out, DialogCorpusError>> + ConditionalSend + '_ {
        self.select_ordered::<A, Forward>(input)
    }

    /// [`select`](Self::select), its lines walked as `W` walks them: in
    /// reverse, the same rows, the greatest sort key first. Each line
    /// scans in reverse, the rows each in-memory store gives (a session
    /// overlay, a memory layer, a staged write, the per-query changes) run
    /// from the last, and the merge takes the greatest head first. The
    /// cells a staged choosing write settles are settled before any
    /// stream is read, whichever the order. A memory store gives its rows
    /// whole either way, so a reverse read of one costs what a forward
    /// read of it does: every row of the window it holds.
    ///
    /// The direction is a type, so that the forward instance has no
    /// reverse code (see [`Backward`]).
    #[allow(clippy::manual_async_fn)]
    fn select_ordered<A: Answer<'a>, W: Walk>(
        &self,
        input: Selector<Constrained>,
    ) -> impl Future<Output = Result<A::Out, DialogCorpusError>> + ConditionalSend + '_ {
        let order = W::ORDER;
        async move {
            #[cfg(test)]
            self.note_selected(&input);
            if input.attribute().is_some_and(is_report) {
                let rows = Box::pin(self.select_report(input)).await?;
                return Ok(A::rows(in_order(rows, order).await?));
            }
            // A relation of the notation's own answers what its rules,
            // stored or laid, derive and no stored fact, in any layer: a
            // fact a peer wrote under a select's report or a stored fold's
            // count changes nothing it answers. A commit writes none
            // ([`refuse_laid_facts`], and any `dialog.` fact is refused).
            //
            // [`refuse_laid_facts`]: crate::rules::error::refuse_laid_facts
            if reads_nothing_stored(&input) {
                let rows: FactStream<'a> = Box::pin(stream::empty());
                return Ok(A::rows(in_order(rows, order).await?));
            }
            let format = self.format().await?;
            self.record_demand(&input, &format.manifest);
            let manifest = format.merged.clone();
            let wanted = input.layer().cloned();
            let named = A::NAMED || wanted.is_some();
            let mut sessions: Vec<FactStream<'a>> = Vec::new();
            let mut staged: Vec<FactStream<'a>> = Vec::new();
            let mut lines: Vec<FactStream<'a>> = Vec::with_capacity(self.sources.len());
            let mut changes: Vec<FactStream<'a>> = Vec::new();
            // The layer of every stream, by the group the stream goes in:
            // empty unless the read names them.
            let mut layers: Vec<(Group, Entity)> = Vec::new();
            // The layer a stream reads, when the read asks for it, and
            // whether the read takes the stream: every stream, unless the
            // read names one layer.
            let layer = |of: &dyn Fn() -> Entity| -> Option<Option<Entity>> {
                if !named {
                    return Some(None);
                }
                let layer = of();
                match &wanted {
                    Some(wanted) if *wanted != layer => None,
                    _ => Some(Some(layer)),
                }
            };

            // The choosing writes this read meets, settled cell by cell:
            // the line's claims they succeed, or succeed and write back, are
            // hidden from the line the writes are bound for, and the values
            // the cells already held are hidden from the layers' own rows,
            // as the commit would write nothing for them.
            // Settled only when a staged layer has a choosing write: a read
            // that meets none takes nothing from the settlement, and does
            // not enter it.
            let settled = if self.layers().iter().any(Staged::has_successions) {
                self.settle_within(&input).await?
            } else {
                Vec::new()
            };
            let succeeds = settled.iter().any(|(_, cells)| {
                cells
                    .iter()
                    .any(|cell| !cell.succeeded.is_empty() || !cell.replaced.is_empty())
            });
            // What the writes bound for the line at `index` succeed: the
            // commit retracts a succeeded claim from that line alone.
            let hidden_in = |index: usize, line: &Manifest| -> Arc<HashSet<SortKey>> {
                Arc::new(
                    settled
                        .iter()
                        .filter(|(layer, _)| self.binds_line(&self.layers()[*layer], index))
                        .flat_map(|(_, cells)| cells.iter())
                        .flat_map(|cell| cell.succeeded.iter().chain(cell.replaced.iter()))
                        .map(|fact| sort_key(fact, line))
                        .collect(),
                )
            };

            // Line streams — each filtered by tombstones from the
            // overlay's retracts so a `tx.retract(x)` (or any user-asserted
            // retract in `with(..)`) suppresses matching source facts, by
            // the retractions staged for the line, and by the line's
            // session tombstones. Each line's stream is filtered with the
            // tombstones keyed under its own manifest, and borrows only
            // `self.env`.
            for (index, (source, line)) in self.sources.iter().zip(&format.lines).enumerate() {
                let Some(layer) = layer(&|| self.line_layer(index)) else {
                    continue;
                };
                // A durable layer standing at a tree this replica cannot
                // read fails the read that takes it, naming the layer and
                // the block, as a branch missing a block does: it is never
                // read as empty or at an older claim.
                if let Some(unread) = source.unread() {
                    return Err(unread);
                }
                self.record_line(index, &format.manifest);
                let raw = W::line(source, self.env, input.clone()).await?;
                let mut hidden = line.tombstones.within(&input);
                if succeeds {
                    hidden = hidden.facts(hidden_in(index, &line.manifest));
                }
                let rows = filter_hidden(raw, hidden, line.manifest.clone());
                let rows = format.aligned(rows, line, order);
                // A read naming no layer reads every line as one stream,
                // and a row of a durable layer says which it came from,
                // so what is deduced from it lies there too. The primary's
                // rows are read as they are.
                lines.push(if index > 0 && layer.is_none() {
                    stamped(rows, self.line_layer(index))
                } else {
                    rows
                });
                layers.extend(layer.map(|layer| (Group::Lines, layer)));
            }

            // Each line's session overlay, read live. Filtered by the
            // retracts staged for its line only: the overlay's own tombstones hide facts
            // *beneath* it, never its own. Pushed only when it has rows,
            // for the same reason the per-query stream is below. An
            // overlay row is the newest fact of its cell: it stands past
            // every edition a commit mints, above every committed row of
            // every line and every staged write, so a cardinality-one read
            // elects it, until the session takes it back. It stands there
            // whatever is committed after it, so what a subscription keeps
            // of it is not outdated by a commit.
            //
            // The edition the next commit mints, found only for a read that
            // meets a staged row: it reads the first line's revision.
            let minted = Cell::new(None);
            let pending = || {
                minted.get().unwrap_or_else(|| {
                    let edition = self.pending_edition();
                    minted.set(Some(edition));
                    edition
                })
            };
            // One window for every in-memory store this read meets, so the
            // key range is built once, and not at all when they are empty.
            let window = Window::new(&input);
            for (index, line) in format.lines.iter().enumerate() {
                let Some(layer) = layer(&|| self.overlay_layer(index)) else {
                    continue;
                };
                let rows = self
                    .line_overlay(index)
                    .select_within(&window, &line.manifest);
                if rows.is_empty() {
                    continue;
                }
                // Each row says which layer it lies in, unless it is the
                // primary's, as a read binding `in` would name it.
                let stamp = Some(self.overlay_layer(index)).filter(|at| *at != memory_layer());
                let rows: FactStream<'a> = Box::pin(stream::iter(
                    ordered(rows, order)
                        .into_iter()
                        .map(move |row| Ok(session_row(row, stamp.as_ref()))),
                ));
                let rows = filter_hidden(rows, line.staged.clone(), line.manifest.clone());
                sessions.push(format.aligned(rows, line, order));
                layers.extend(layer.map(|layer| (Group::Sessions, layer)));
            }

            // Each memory layer, read live and filtered the same way: a
            // layer's own tombstones hide facts beneath it, never its own. Its
            // rows stand where a session overlay's do.
            for (index, (name, memory)) in self.memories().iter().enumerate() {
                let Some(layer) = layer(&|| name.clone()) else {
                    continue;
                };
                let rows = memory.select_within(&window, &manifest);
                if rows.is_empty() {
                    continue;
                }
                let stamp = Some(name.clone()).filter(|at| *at != memory_layer());
                let rows: FactStream<'a> = Box::pin(stream::iter(
                    ordered(rows, order)
                        .into_iter()
                        .map(move |row| Ok(session_row(row, stamp.as_ref()))),
                ));
                // Filtered with what is staged for this layer alone: a
                // retraction staged for the primary, or for another layer,
                // leaves this layer's row, as its commit does.
                let rows = match format.memories.get(index) {
                    Some(hidden) => filter_hidden(rows, hidden.clone(), manifest.clone()),
                    None => rows,
                };
                sessions.push(rows);
                layers.extend(layer.map(|layer| (Group::Sessions, layer)));
            }

            // Overlay stream — the per-query changes, read in the lines'
            // format so the rows order as the tree's own. The overlay always
            // carries facts (session metadata at minimum), but MATCHES the
            // typical fact selector rarely: a join's inner premise probes one
            // entity per outer binding, and pushing an empty overlay stream
            // anyway forced the k-way merge (and its per-row sort keys) on
            // every one of those probes. Push the overlay's materialized
            // result only when it has rows, so the single-source common case
            // flows through `merge_grouped`'s passthrough arm.
            if let Some(layer) = layer(&session_layer) {
                let overlay = self.overlay.select_within(&window, &manifest);
                if !overlay.is_empty() {
                    let at = session_layer();
                    changes.push(Box::pin(stream::iter(
                        ordered(overlay, order)
                            .into_iter()
                            .map(move |row| Ok(FactView::from(row.fact).in_layer(at.clone()))),
                    )));
                    layers.extend(layer.map(|layer| (Group::Changes, layer)));
                }
            }

            // Staged layers — a range read each, in the lines' format, and
            // pushed only when they have rows, for the same reason. A staged
            // row is a write the transaction will commit, so it stands at
            // the edition that commit mints, equal to every other write of
            // the transaction: a read over the transaction elects as a read
            // after the commit will.
            for (index, store) in self.layers().iter().enumerate() {
                let Some(layer) = layer(&|| store.layer().cloned().unwrap_or_else(memory_layer))
                else {
                    continue;
                };
                let mut rows = store.select_within(&window, &manifest);
                let settled = settled.iter().filter(|(at, _)| *at == index);
                let renewed = settled.clone().flat_map(|(_, cells)| cells);
                let renewed = renewed.flat_map(|cell| cell.renewed.iter().cloned());
                let mut again = Changes::new();
                for Fact { the, of, is } in renewed {
                    dialog_corpus::Update::associate(
                        &mut again,
                        the,
                        of,
                        is,
                        dialog_corpus::Cardinality::Many,
                    );
                }
                if !again.is_empty() {
                    rows.extend(Staged::from(again).select_within(&window, &manifest));
                }
                if rows.is_empty() {
                    continue;
                }
                let held: HashSet<SortKey> = settled
                    .flat_map(|(_, cells)| cells.iter())
                    .flat_map(|cell| cell.held.iter().chain(cell.succeeded.iter()))
                    .map(|fact| sort_key(fact, &manifest))
                    .collect();
                let pending = pending();
                let stamp = store.layer().cloned().filter(|at| *at != memory_layer());
                let rows: FactStream<'a> = Box::pin(stream::iter(
                    ordered(rows, order)
                        .into_iter()
                        .map(move |fact| Ok(pending_in(fact, pending, stamp.as_ref()))),
                ));
                if held.is_empty() {
                    staged.push(rows);
                } else {
                    staged.push(filter_hidden(
                        rows,
                        Hidden::default().facts(Arc::new(held)),
                        manifest.clone(),
                    ));
                }
                layers.extend(layer.map(|layer| (Group::Staged, layer)));
            }

            // Most reads meet the lines alone, and take their streams as
            // they are.
            let mut streams: Vec<FactStream<'a>> =
                if sessions.is_empty() && staged.is_empty() && changes.is_empty() {
                    lines
                } else {
                    sessions
                        .into_iter()
                        .chain(staged)
                        .chain(lines)
                        .chain(changes)
                        .collect()
                };
            if let Some(ages) = &self.ages {
                streams = streams
                    .into_iter()
                    .map(|rows| -> FactStream<'a> {
                        let ages = Arc::clone(ages);
                        Box::pin(rows.map_ok(move |row| ages.aged(row)))
                    })
                    .collect();
            }
            // A read naming no relation (its relation unbound, a prefix
            // of one, a name or a range) answers no stored fact under a
            // relation of the notation's own, as a read naming one does
            // not: each row's relation is compared with the namespace,
            // borrowed from the row, and the rare one under it is told.
            if unnamed_may_reach_laid(&input) {
                streams = streams
                    .into_iter()
                    .map(|rows| -> FactStream<'a> {
                        Box::pin(rows.try_filter(|row| ready(!laid_row(row))))
                    })
                    .collect();
            }
            if !A::NAMED {
                return Ok(A::rows(merge_grouped(
                    streams,
                    manifest,
                    format.keys,
                    order,
                )));
            }
            // The layers in the streams' order: the groups are gathered in
            // another order than they are merged in.
            layers.sort_by_key(|(group, _)| *group);
            let layers = layers.into_iter().map(|(_, layer)| layer).collect();
            Ok(A::layered(Reads {
                streams,
                layers,
                manifest,
                keys: format.keys,
                order,
            }))
        }
    }
}

/// Whether `input` names no relation, and may answer one only the
/// notation lays, every one of which begins `dialog.n`: its relation
/// unbound, or bound by a prefix, a range or a name its bounds let reach
/// that namespace. A read that names its relation pays nothing here, and
/// so does one whose prefix lies elsewhere (`xyz.`) or whose range lies
/// wholly below or above the namespace. The rest, an entity's or a
/// value's every fact among them, pay twice: once per read, a boxed
/// filter over each of its streams (one allocation each; measured at
/// about a thousand instructions on a read of one entity's two facts), and
/// once per row, the comparison [`laid_row`] makes. A name alone does not
/// keep a read out of the namespace: the notation's relations are named
/// as the author's are.
fn unnamed_may_reach_laid(input: &Selector<Constrained>) -> bool {
    let namespace = NAMESPACE.as_bytes();
    // An upper bound that does not admit the namespace itself admits
    // nothing in it; a lower bound above every name that begins with it
    // admits nothing in it either.
    let below = input
        .attribute_upper()
        .is_some_and(|upper| !upper.admits(namespace, false));
    let above = input.attribute_lower().is_some_and(|lower| {
        let bound = lower.attribute.as_bytes();
        bound > namespace && !bound.starts_with(namespace)
    });
    input.attribute().is_none()
        && !below
        && !above
        && input
            .attribute_prefix()
            .is_none_or(|prefix| prefix.starts_with(NAMESPACE) || NAMESPACE.starts_with(prefix))
}

/// Whether `input` reads a relation of the notation's own ([`is_own`]), of
/// which no stored fact is an answer.
fn reads_nothing_stored(input: &Selector<Constrained>) -> bool {
    input
        .attribute()
        .is_some_and(|attribute| is_own(attribute.as_str()))
}

/// Whether `row` is a stored fact under a relation of the notation's own
/// ([`is_own`]): its relation's bytes, borrowed from the row, are
/// compared with the namespace first, so a row under any other relation
/// costs one comparison.
fn laid_row(row: &FactView) -> bool {
    row.the_bytes()
        .is_ok_and(|the| the.starts_with(NAMESPACE.as_bytes()) && from_utf8(&the).is_ok_and(is_own))
}

/// A write `fact` pending at `edition`, read from `layer` when that is
/// not the primary (see [`FactView::in_layer`]).
fn pending_in(fact: Fact, edition: Edition, layer: Option<&Entity>) -> FactView {
    let view = FactView::pending(fact, edition);
    match layer {
        Some(layer) => view.in_layer(layer.clone()),
        None => view,
    }
}

/// The rows an in-memory store gives, in key order, run in `order`.
fn ordered<T>(mut rows: Vec<T>, order: Order) -> Vec<T> {
    if order == Order::Descending {
        rows.reverse();
    }
    rows
}

/// A row of a session layer: [`pending_in`] past every edition a commit
/// mints, at its place among the rows of the session layers (see
/// [`Moment`]).
fn session_row(row: Row, layer: Option<&Entity>) -> FactView {
    let view = FactView::pending_in_order(row.fact, Edition::LATEST, row.written.count());
    match layer {
        Some(layer) => view.in_layer(layer.clone()),
        None => view,
    }
}

/// `rows`, each read from `layer` (see [`FactView::in_layer`]).
fn stamped<'a>(rows: FactStream<'a>, layer: Entity) -> FactStream<'a> {
    Box::pin(rows.map(move |row| row.map(|view| view.in_layer(layer.clone()))))
}

/// The groups a read's streams go into the merge by, in that order.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Group {
    Sessions,
    Staged,
    Lines,
    Changes,
}

// A range-size estimate for the planner's merge-versus-fold choice:
// the range's edge paths per line, summed, over the lines the selector
// reads: another line's blocks would be read for nothing, and its facts
// counted into a range the scan never walks. The `Changes` overlay is not
// consulted (small, and irrelevant to the order-of-magnitude answer a
// strategy heuristic needs). Summing lines is an upper bound — a fact
// on two lines counts twice — which is the safe direction for a "how
// broad is this range" question. `None` from every line (all empty)
// yields `None`.
#[dialog_capability::provider]
impl Provider<Estimate> for QueryEnv<'_> {
    async fn execute(
        &self,
        input: Selector<Constrained>,
    ) -> Result<Option<u64>, DialogCorpusError> {
        let mut total: Option<u64> = None;
        let env: &dyn TreeEnv = self.env;
        let input = &input;
        let estimates = of_each(&self.sources, async |line, source| {
            if !self.reads_line(input, line) {
                return Ok(None);
            }
            crate::Select::from_view(source.as_view(), input.clone())
                .estimate(env)
                .await
        });
        for estimate in estimates.await {
            if let Some(estimate) = estimate? {
                total = Some(total.unwrap_or(0).saturating_add(estimate));
            }
        }
        Ok(total)
    }
}

#[dialog_capability::provider]
impl Provider<Narrowest> for QueryEnv<'_> {
    async fn execute(
        &self,
        input: Vec<Selector<Constrained>>,
    ) -> Result<Option<usize>, DialogCorpusError> {
        let env: &dyn TreeEnv = self.env;
        let reads = input.iter().map(|selector| async move {
            let extents = of_each(&self.sources, |_, source| {
                crate::Select::from_view(source.as_view(), selector.clone()).extent(env)
            });
            // A line with no tree has none for any of the reads.
            let extents = extents.await.into_iter().filter_map(Result::transpose);
            extents.collect::<Result<Vec<_>, _>>()
        });
        let extents = Extents::new(try_join_all(reads).await?);
        Ok(extents.narrowest(Narrowest::TOGETHER, &env).await?)
    }
}

#[dialog_capability::provider]
impl Provider<AtMost> for QueryEnv<'_> {
    async fn execute(&self, input: Selector<Constrained>) -> Option<u64> {
        let mut total = 0u64;
        for (line, source) in self.sources.iter().enumerate() {
            if self.reads_line(&input, line) {
                let select = crate::Select::from_view(source.as_view(), input.clone());
                total = total.saturating_add(select.at_most(self.env as &dyn TreeEnv).await?);
            }
        }
        Some(total)
    }
}

#[dialog_capability::provider]
impl Provider<AtHand> for QueryEnv<'_> {
    async fn execute(&self, input: Selector<Constrained>) -> bool {
        // Where nothing can be fetched, there is nothing to spare.
        if !self.fetches() {
            return true;
        }
        for (line, source) in self.sources.iter().enumerate() {
            if !self.reads_line(&input, line) {
                continue;
            }
            let select = crate::Select::from_view(source.as_view(), input.clone());
            if !select.at_hand(self.env as &dyn TreeEnv).await {
                return false;
            }
        }
        true
    }
}

#[dialog_capability::provider]
impl Provider<EachAtHand> for QueryEnv<'_> {
    async fn execute(&self, input: Vec<Selector<Constrained>>) -> bool {
        if !self.fetches() {
            return true;
        }
        for source in &self.sources {
            let view = source.as_view();
            if !crate::Select::each_at_hand(view, &input, &(self.env as &dyn TreeEnv)).await {
                return false;
            }
        }
        true
    }
}

// A `Preload` hint forwards to the underlying env's ambient queue —
// the enqueue half of speculative replication; whichever driven
// evaluation stream polls next does the fetching (see
// `crate::repository::fetch`). Forwarding is the whole point of the
// ambient design: every construction site (plain queries,
// subscriptions, transaction queries) emits hints with no per-path
// wiring, and the env's budget decides whether anyone listens.
//
// The one exception is an env none of whose lines has a remote: the
// job a hint becomes warms this query's own lines, and with nowhere to
// fetch from it does nothing (see `warm_source`). Such an env refuses
// hints, which also tells an evaluator to stop composing them: a
// selection that hands each scan many rows otherwise queues a hint per
// row only for it to be dropped. So is a hint of a relation no stored fact
// answers for: its read asks no line for anything.
#[dialog_capability::provider]
impl Provider<Preload> for QueryEnv<'_> {
    async fn execute(&self, input: PreloadRequest) -> bool {
        // Warming ahead of demand has something to do only for a line whose
        // misses hydrate from somewhere.
        if !self.fetches() || reads_nothing_stored(&input.selector) {
            return false;
        }
        // A lookup of a row this query holds is this query's own: taken
        // where its rows are driven, and by nobody else's queue.
        if input.likelihood == Likelihood::Needed {
            return self.ahead.ambient.get().is_some()
                && self
                    .ahead
                    .needed
                    .get_or_init(Box::default)
                    .preload(PreloadRequest {
                        likelihood: Likelihood::Likely,
                        ..input
                    });
        }
        Provider::<Preload>::execute(self.env, input).await
    }
}

#[dialog_capability::provider]
impl Provider<Lookahead> for QueryEnv<'_> {
    async fn execute(&self, holding: Holding) -> Outlook {
        let ahead = &self.ahead;
        let place =
            (holding.place).unwrap_or_else(|| ahead.places.fetch_add(1, AtomicOrdering::Relaxed));
        let mut held = ahead.held.lock();
        match holding.now {
            0 => held.remove(&place),
            rows => held.insert(place, rows),
        };
        let after = held.range(place + 1..).map(|(_, rows)| rows).sum();
        drop(held);
        let mut outlook = Outlook {
            place,
            held: after,
            waited: (ahead.poll.get()).is_some_and(|(ambient, began)| ambient.fetched() > *began),
            ..Outlook::default()
        };
        let Some(ambient) = ahead.ambient.get() else {
            return outlook;
        };
        let began = ahead.began.get().copied().unwrap_or_default();
        // Whether any line can fetch what it lacks is left to the first
        // hint, which is refused where none can: a read of one row gives no
        // hint, and asking the routes costs more than the rest of this.
        outlook.likelihood = match ambient.listening() {
            true => Some(Likelihood::Likely),
            // The poll of a live query evaluates more than once. What one
            // of them waited for says as much of the next.
            false => (outlook.waited || ambient.fetched() > began).then_some(Likelihood::Needed),
        };
        outlook
    }
}

/// Whether `load` asks for a block anywhere the query reads (the
/// resolver's wildcard archive, see [`dialog_query::resolver::anywhere`])
/// rather than in one catalog.
fn anywhere(subject: &dialog_capability::Did) -> bool {
    Subject::from(subject.clone()).is_any()
}

// The spilled-value load behind `tree/value`: the same line-by-line
// walk as `Load`, reading each line's spill lane (its blob store, then
// the block catalog for values spilled before they moved to blobs,
// hydrating as a fact scan does). Spilled values are not nodes, so the
// node cache is not consulted. A load of one archive's value is that
// archive's, read through the env.
#[dialog_capability::provider]
impl<'a> Provider<BlobLoad> for QueryEnv<'a> {
    async fn execute(&self, load: BlobLoad) -> Result<Option<Buffer>, ArchiveError> {
        if !anywhere(load.archive.subject()) {
            return load.perform(self.env).await;
        }
        for source in &self.sources {
            let line = BlobLoad {
                archive: source.as_view().archive(),
                ..load.clone()
            };
            if let Some(bytes) = line.perform(self.env).await? {
                return Ok(Some(bytes));
            }
        }
        Ok(None)
    }
}

// A load of a block anywhere the query reads (the resolver's wildcard
// archive) is tried line by line, each line's catalog in turn; a load of
// one catalog's block is that catalog's, read through the env.
#[dialog_capability::provider]
impl<'a> Provider<ArchiveLoad> for QueryEnv<'a> {
    async fn execute(&self, load: ArchiveLoad) -> Result<Option<Buffer>, ArchiveError> {
        if !anywhere(load.catalog.subject()) {
            return load.perform(self.env).await;
        }
        for source in &self.sources {
            let line = ArchiveLoad {
                catalog: source.as_view().catalog(),
                ..load.clone()
            };
            if let Some(block) = line.perform(self.env).await? {
                return Ok(Some(block));
            }
        }
        Ok(None)
    }
}

// A node read anywhere the query reads (the wildcard subject) is tried line
// by line, each line's subject in turn, through the env: the env answers from the node cache it
// holds for the line's repository, its store, or a hydration, so a resolver
// join that re-resolves the same reference once per outer row reads the
// node once. A read of one subject's node is that subject's.
/// A node is its hash, whichever line holds it, so the lines the env
/// answers at once are taken first and the rest waited on only when none
/// of those had it.
impl<'a> Provider<nodes::Read<CorpusNode>> for QueryEnv<'a> {
    fn execute(
        &self,
        read: nodes::Read<CorpusNode>,
    ) -> Resume<'_, Result<Option<CorpusNode>, DialogSearchTreeError>> {
        if !anywhere(read.subject.did()) {
            return read.perform(self.env);
        }
        let mut pending = Vec::new();
        for source in &self.sources {
            let mut line = read.clone();
            line.subject = source.as_view().subject();
            match line.perform(self.env).into_now() {
                Ok(Ok(Some(node))) => return Resume::now(Ok(Some(node))),
                Ok(Ok(None)) => {}
                Ok(Err(error)) => return Resume::now(Err(error)),
                Err(reading) => pending.push(reading),
            }
        }
        if pending.is_empty() {
            return Resume::now(Ok(None));
        }
        Resume::later(async move {
            for reading in pending {
                if let Some(node) = reading.await? {
                    return Ok(Some(node));
                }
            }
            Ok(None)
        })
    }
}

impl<'a> Provider<nodes::Preload<CorpusNode>> for QueryEnv<'a> {
    fn execute(&self, preload: nodes::Preload<CorpusNode>) -> Resume<'_, ()> {
        if !anywhere(preload.subject.did()) {
            return preload.perform(self.env);
        }
        let mut pending = Vec::new();
        for source in &self.sources {
            let mut line = preload.clone();
            line.subject = source.as_view().subject();
            if let Err(preloading) = line.perform(self.env).into_now() {
                pending.push(preloading);
            }
        }
        if pending.is_empty() {
            return Resume::now(());
        }
        Resume::later(async move {
            for preloading in pending {
                preloading.await;
            }
        })
    }
}

// Nodes are written where the commit says, through the env.
impl<'a> Provider<nodes::Write<CorpusNode>> for QueryEnv<'a> {
    fn execute(
        &self,
        write: nodes::Write<CorpusNode>,
    ) -> Resume<'_, Result<(), DialogSearchTreeError>> {
        write.perform(self.env)
    }
}

/// How rules are looked up: by an attribute they derive
/// (`dialog.rule/derives`, keyed by the attribute's `on:` entity). A
/// rule's `conclusion` fact is kept for tooling and is not read here:
/// every install writes the `derives` index, and a rule an earlier
/// release installed without it is inert until
/// [`Branch::migrate`](crate::Branch::migrate).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Index {
    Deriving,
}

impl Index {
    fn selector(self, key: &Entity) -> Selector<Constrained> {
        match self {
            Index::Deriving => derives_selector(key),
        }
    }
}

impl<'a> QueryEnv<'a> {
    /// Read a `dialog.rule/*` selector against a single line's committed
    /// tree only (NOT the overlay) and collect the matching facts.
    /// The durable layer's reads must be tree-only so the head-keyed
    /// discovery cache stays correct — overlay rules are handled
    /// separately, fresh, by the transient layer.
    async fn select_tree(
        &self,
        source: &Source,
        selector: Selector<Constrained>,
    ) -> Result<Vec<Fact>, DialogCorpusError> {
        Ok(self
            .select_tree_since(source, selector)
            .await?
            .into_iter()
            .map(|(fact, _)| fact)
            .collect())
    }

    /// What `source` stores under `dialog.rule/source` of `rule`.
    async fn stored_sources(
        &self,
        source: &Source,
        rule: &Entity,
    ) -> Result<Vec<Fact>, DialogCorpusError> {
        // Read by attribute, a body does not bring the block its rule lies
        // in by entity. In a small space the facts the rule reads lie there
        // too, and would wait for it later. So this read asks for it and does
        // not wait, unless the embedder wants nothing fetched on a guess. A
        // request is walked down every line, so in a stack it would fetch
        // from the lines that lack the rule as well.
        let by_entity = source_selector(rule);
        let ambient = self.ahead.ambient.get();
        let alone = self.sources.len() == 1
            && self.verdict.is_none()
            && ambient.is_some_and(|queue| queue.listening());
        if alone {
            let request = PreloadRequest {
                selector: by_entity,
                likelihood: Likelihood::Needed,
            };
            Provider::<Preload>::execute(self, request).await;
        }
        let facts = self
            .select_tree(source, stored_source_selector(rule))
            .await?;
        Ok(sources_of(rule, facts))
    }

    /// The rows of `source` that `selector` names, read whole: every read
    /// of the rules a line holds. One that fails is judged where a reader
    /// goes on without what is not held ([`noting_unheld`](Self::noting_unheld)),
    /// by the same read made of the local archive alone ([`judge_read`]).
    async fn rule_rows(
        &self,
        source: &Source,
        selector: Selector<Constrained>,
    ) -> Result<Vec<FactView>, DialogCorpusError> {
        // An evaluation has no verdict, and reads once.
        let again = self
            .verdict
            .as_ref()
            .map(|verdict| (verdict, selector.clone()));
        let read = async {
            select_from_source(source, self.env, selector)
                .await?
                .try_collect::<Vec<_>>()
                .await
        }
        .await;
        match (read, again) {
            (Err(error), Some((verdict, selector))) => {
                Box::pin(self.held_rows(source, selector, error, &verdict.unheld)).await
            }
            (read, _) => read,
        }
    }

    /// What a read of rules that failed with `error` finds in the local
    /// archive alone, `unheld` set where that does not hold it all.
    async fn held_rows(
        &self,
        source: &Source,
        selector: Selector<Constrained>,
        error: DialogCorpusError,
        unheld: &AtomicBool,
    ) -> Result<Vec<FactView>, DialogCorpusError> {
        let reason = error.to_string();
        let held = Local(self.env);
        let again = async {
            let reads: &dyn TreeEnv = &held;
            Ok(crate::Select::from_view(source.as_view(), selector)
                .execute_boxed(reads)
                .await?
                .try_collect::<Vec<_>>()
                .await?)
        };
        match judge_read(error.into(), again).await {
            Ok(Ok(rows)) => Ok(rows),
            Ok(Err(_)) => {
                unheld.store(true, AtomicOrdering::Relaxed);
                Err(DialogCorpusError::Storage(reason))
            }
            Err(CommitError::Fact(error)) => Err(error),
            Err(_) => Err(DialogCorpusError::Storage(reason)),
        }
    }

    /// This environment, noting in the handle returned with it whether a
    /// read of rules met something this replica neither holds nor could
    /// fetch now ([`Unreached`]).
    pub(crate) fn noting_unheld(&self) -> (Self, Unreached) {
        let unheld = Unreached::default();
        let mut view = self.clone();
        view.verdict = Some(Arc::new(Verdict {
            judged: None,
            unheld: unheld.0.clone(),
            derived: None,
        }));
        (view, unheld)
    }

    /// [`select_tree`](Self::select_tree), each fact with the standing
    /// of the first commit it has held since: a fact written again while
    /// it holds is no newer for it ([`FactView::first_standing`]).
    async fn select_tree_since(
        &self,
        source: &Source,
        selector: Selector<Constrained>,
    ) -> Result<Vec<(Fact, Standing)>, DialogCorpusError> {
        // Rule-discovery reads are demand too: a rule committed
        // later for a subscribed concept lands in this range and
        // must re-trigger the subscription. Recorded as *rule*
        // demand: a hit here invalidates the whole result, not one
        // entity's slice.
        let manifest = &self.format().await?.manifest;
        self.read_rules(&selector, manifest);
        // Rule bodies are hydrated from the full fact, so this read
        // genuinely needs owned rows; it is head-cached, not per-query hot.
        let rows = self.rule_rows(source, selector).await?;
        let mut facts = Vec::with_capacity(rows.len());
        for row in rows {
            let fact = match row.to_owned() {
                Ok(fact) => fact,
                Err(DialogCorpusError::CorruptEntry(reason)) => {
                    dialog_corpus::pass_over(row.key(), reason);
                    continue;
                }
                Err(error) => return Err(error),
            };
            let standing = Standing::new(row.first_standing());
            facts.push((fact, standing));
        }
        Ok(facts)
    }

    /// The rules under `index` at `key` held in `overlay`: a line's
    /// session overlay or the query's own. Two range reads each, and a
    /// body is hydrated once per content address. Recorded as rule
    /// demand, so a subscription re-evaluates when an overlay rule for
    /// the concept or attribute arrives or goes.
    fn overlay_rules(
        &self,
        overlay: &Ephemeral,
        index: Index,
        key: &Entity,
        manifest: &Manifest,
    ) -> Result<Vec<Resolved>, EvaluationError> {
        let conclusions = index.selector(key);
        self.read_rules(&conclusions, manifest);
        let entities = rule_entities(overlay.scan(&conclusions));
        let mut rules = Vec::with_capacity(entities.len());
        for rule_entity in entities {
            let sources = source_selector(&rule_entity);
            self.read_rules(&sources, manifest);
            let bodies = source_bodies(overlay.scan(&sources));
            if let Some(found) = self.found_rule(rule_entity, bodies, false) {
                rules.push(found.map(|rule| (rule, Installed::Pending)));
            }
        }
        Ok(rules)
    }

    /// The rules a staged layer holds under `index` at `key`: two range
    /// reads, noted as an overlay's are. A body that does not hydrate is
    /// skipped.
    fn staged_rules(
        &self,
        layer: &Staged,
        index: Index,
        key: &Entity,
        manifest: &Manifest,
    ) -> Vec<Resolved> {
        let conclusions = index.selector(key);
        self.read_rules(&conclusions, manifest);
        let entities = rule_entities(layer.scan(&conclusions));
        // A rule put back as it stood before it left was installed when it
        // was; any other here is not committed yet.
        let earlier = self.earlier();
        let holds = layer.layer().cloned().unwrap_or_else(memory_layer);
        let mut rules = Vec::with_capacity(entities.len());
        for rule_entity in entities {
            let sources = source_selector(&rule_entity);
            self.read_rules(&sources, manifest);
            let installed = earlier
                .as_ref()
                .and_then(|earlier| earlier.installed(&holds, &rule_entity, key))
                .unwrap_or(Installed::Pending);
            let bodies = source_bodies(layer.scan(&sources));
            if let Some(found) = self.found_rule(rule_entity, bodies, true) {
                rules.push(found.map(|rule| (rule, installed)));
            }
        }
        rules
    }

    /// The rule stored under `rule_entity`, of the `bodies` this read
    /// found there, from the first line's body cache when the same bytes
    /// were decoded before. The rule is the body that hashes to the entity
    /// ([`own_body`]), whatever a peer stored beside it. A body under an
    /// entity it does not hash to is
    /// forged, corrupt, or stored by an earlier release (which
    /// `Branch::migrate` re-installs), and is inert, as at commit.
    /// So is a body this release does not decode: one spelling the picks
    /// 0.3 and 0.4 wrote, which the upgrade rewrites where it can, or one
    /// in a later format. No read fails over it.
    /// `None` for a rule that is inductive, which a deductive index does
    /// not name, and for one about syntax, which it does; the error, with the rule's entity, where no body there is
    /// a rule here.
    ///
    /// Where `held` says the bodies are stored on a line or a staged
    /// layer, a rule concluding a relation only the notation lays is no
    /// rule ([`stored`]): set aside, and reported. Such a rule is left out
    /// of every read that reaches it, and each says so
    /// (`Entry::RuleSkipped`, `RuleError::Reserved`), a read of the laid
    /// relation itself included: a read leaving out a rule that concludes
    /// something it asks for says so, whatever else the rule concludes.
    fn found_rule(&self, rule_entity: Entity, bodies: Vec<Value>, held: bool) -> Option<Found> {
        match self.own(&rule_entity, bodies, held)? {
            Ok(Hydrated::Deductive(rule)) => Some(Ok(rule)),
            Ok(Hydrated::Inductive(_) | Hydrated::Syntax(_)) => None,
            Err(error) => Some(Err((rule_entity, error))),
        }
    }

    /// What is said of `error`, why a body under `entity` is no rule here:
    /// of one of an earlier release, what the upgrade does with each of the
    /// bodies `older` there, by its format. Telling that rewrites the body,
    /// so it is asked only where it is said, and remembered.
    fn said_of(&self, entity: &Entity, error: &RuleError, older: &[(u64, Value)]) -> Vec<String> {
        let Some(format) = error.older() else {
            return vec![error.to_string()];
        };
        let cache = self.kept_rules();
        let mut said = Vec::new();
        for (_, body) in older.iter().filter(|(of, _)| *of == format) {
            let told = || left_behind(entity, body).map(|left| left.to_string().into());
            let left = match &cache {
                Some(cache) => cache.left(entity, body, told),
                None => told(),
            };
            let advised = error.advised(left.as_deref());
            if !said.contains(&advised) {
                said.push(advised);
            }
        }
        said
    }

    /// What `entity`, holding `bodies`, is ([`own_body`]), each judged as
    /// [`stored_judged`](Self::stored_judged) does, through the rule cache
    /// this read keeps rules in ([`RuleCache::own`](crate::RuleCache::own)).
    fn own(
        &self,
        entity: &Entity,
        bodies: Vec<Value>,
        held: bool,
    ) -> Option<Result<Hydrated, RuleError>> {
        match self.kept_rules() {
            Some(cache) => cache.own(entity, bodies, held),
            None => own_body(bodies, |body| self.stored_judged(entity, body, held)),
        }
    }

    /// What `body`, under `entity`, is: where `held` says it is stored on a
    /// line or a staged layer, [`judged`](Self::judged), and no rule where it
    /// concludes a relation only the notation lays. Elsewhere it may be a rule
    /// that no branch stores ([`judge_laid`]).
    fn stored_judged(
        &self,
        entity: &Entity,
        body: &Value,
        held: bool,
    ) -> Result<Hydrated, RuleError> {
        match (held, self.kept_rules()) {
            (true, _) => stored_as(self.judged(entity, body), laid),
            (false, Some(cache)) => cache.judged_laid(entity, body),
            (false, None) => judge_laid(entity, body),
        }
    }

    /// What `body`, stored under `entity`, is on this release,
    /// through the rule cache this read keeps rules in, which remembers
    /// either outcome: a body that did not compile is judged once, as
    /// one that did.
    fn judged(&self, entity: &Entity, body: &Value) -> Result<Hydrated, RuleError> {
        match self.kept_rules() {
            Some(cache) => cache.judged(entity, body),
            None => judge(entity, body),
        }
    }

    /// The cache this read keeps judged rules, assembled rule sets and
    /// derived relations in: the first line's, which lasts as long as
    /// its branch is open, or for a read with no line its own, which
    /// lasts as long as the query.
    fn kept_rules(&self) -> Option<SharedRuleCache> {
        match self.sources.first() {
            Some(source) => Some(source.as_view().rule_cache()),
            None => self
                .own
                .as_ref()
                .map(|own| own.get_or_init(SharedRuleCache::default).clone()),
        }
    }

    /// The committed rule entities under `index` at `key` on `source`,
    /// each with the standing of the commit it is indexed since: discovery
    /// alone, no body read. Cached per key and rules root; a commit of rule
    /// facts, a pull or a merge re-scans.
    async fn durable_rule_entities(
        &self,
        source: &Source,
        index: Index,
        key: &Entity,
    ) -> Result<Vec<(Entity, Installed)>, EvaluationError> {
        let cache = source.as_view().rule_cache();
        let rules = cache.rules_root(source.as_view().root());
        let discovered = match index {
            Index::Deriving => cache.derived(key, rules),
        };
        if let Some(entities) = discovered {
            // Served from an earlier discovery, the read is still one the
            // rule set assembled from it depends on.
            self.read_rules(&index.selector(key), &self.format().await?.manifest);
            return Ok(entities);
        }
        // The moment any resolution scans cold, the whole
        // `dialog.rule/*` region is committed work: this
        // concept's rules read it now, and every concept its
        // rule bodies reference reads it next (rule premises
        // recurse). The region is small — rules, not facts —
        // so hint both spans whole and let the ambient driver
        // replicate them level-parallel while this walk
        // demand-reads; closure depth then finds it local.
        // A verdict on a commit reads what the commit's rules reach and
        // asks for no more: they may be few of the rules a line holds.
        if self.verdict.is_none() {
            for attribute in [conclusion_attr(), derives_attr(), source_attr()] {
                let listening = Provider::<Preload>::execute(
                    self,
                    PreloadRequest {
                        selector: Selector::new().the(attribute),
                        likelihood: Likelihood::Likely,
                    },
                )
                .await;
                if !listening {
                    break;
                }
            }
        }
        let claims = self
            .select_tree_since(source, index.selector(key))
            .await
            .map_err(|e| EvaluationError::Store(format!("rule index lookup: {e:?}")))?;
        let entities: Vec<(Entity, Installed)> = claims
            .into_iter()
            .map(|(claim, standing)| (claim.of, Installed::Committed(standing)))
            .collect();
        match index {
            Index::Deriving => cache.record_derived(key.clone(), rules, entities.clone()),
        }
        Ok(entities)
    }

    /// `entities`, the rules the line at `line` indexes at `key`, as they
    /// stood before what arrived where that is what is read (see
    /// [`Composite::earlier`]).
    fn standing_rules(
        &self,
        line: usize,
        key: &Entity,
        mut entities: Vec<(Entity, Installed)>,
    ) -> Vec<(Entity, Installed)> {
        if let Some(earlier) = self.earlier() {
            let layer = self.line_layer(line);
            entities.retain(|(rule, _)| self.stands(line, rule));
            for (rule, installed) in &mut entities {
                if let Some(then) = earlier.installed(&layer, rule, key) {
                    *installed = then;
                }
            }
        }
        entities
    }

    /// Whether `rule`, which the line at `line` stores, is read as stored
    /// (see [`Composite::earlier`]).
    fn stands(&self, line: usize, rule: &Entity) -> bool {
        self.earlier()
            .is_none_or(|earlier| !earlier.lacks(&self.line_layer(line), rule))
    }

    /// Read the rules every line stores whole, so that what is asked of
    /// each of them after it is answered from memory: two ranges of each
    /// line, all read together, where a read of every rule would look each
    /// one up in every line. The ranges hold facts of rules with no body too,
    /// as a peer may write them, so a block of those that no store reaches
    /// fails the read as one of a rule in force does.
    async fn read_every_rule(&self) -> Result<(), EvaluationError> {
        let failed =
            |e: DialogCorpusError| EvaluationError::Store(format!("rule index scan: {e:?}"));
        self.ahead
            .rules
            .get_or_try_init(|| async {
                of_each(&self.sources, |_, source| async move {
                    let (derives, bodies) = try_join(
                        self.select_tree_since(source, Selector::new().the(derives_attr())),
                        self.select_tree(source, Selector::new().the(source_attr())),
                    )
                    .await
                    .map_err(failed)?;
                    let mut stored = StoredRules::default();
                    for (fact, standing) in derives {
                        if let Value::Entity(on) = fact.is {
                            let rule = (fact.of, Installed::Committed(standing));
                            stored.deriving.entry(on).or_default().push(rule);
                        }
                    }
                    for fact in bodies {
                        if is_body(&fact.is) {
                            stored.bodies.entry(fact.of).or_default().push(fact.is);
                        }
                    }
                    Ok::<_, EvaluationError>(stored)
                })
                .await
                .into_iter()
                .collect()
            })
            .await?;
        Ok(())
    }

    /// The rules the line at `line` stores, where they are
    /// [read whole](Self::read_every_rule).
    fn stored_rules(&self, line: usize) -> Option<&StoredRules> {
        self.ahead.rules.get()?.get(line)
    }

    /// [`durable_rules`](Self::durable_rules), of `stored`. The reads are
    /// recorded as the lookups they stand for.
    fn rules_among(
        &self,
        line: usize,
        stored: &StoredRules,
        index: Index,
        key: &Entity,
        manifest: &Manifest,
    ) -> Vec<Resolved> {
        self.read_rules(&index.selector(key), manifest);
        let listed = match index {
            Index::Deriving => stored.deriving.get(key).cloned().unwrap_or_default(),
        };
        self.standing_rules(line, key, listed)
            .into_iter()
            .filter_map(|(rule, installed)| {
                self.read_rules(&source_selector(&rule), manifest);
                let bodies = stored.bodies.get(&rule).cloned().unwrap_or_default();
                let found = self.found_rule(rule, bodies, true)?;
                Some(found.map(|body| (body, installed)))
            })
            .collect()
    }

    async fn durable_rules(
        &self,
        line: usize,
        source: &Source,
        index: Index,
        key: &Entity,
    ) -> Result<Vec<Resolved>, EvaluationError> {
        // None stored is looked for: a peer's that concludes what a query
        // does is set aside, and reported under `dialog.rule/invalid`.
        if derived_relation(key).is_some_and(is_queried) {
            return Ok(Vec::new());
        }
        if let Some(stored) = self.stored_rules(line) {
            let manifest = &self.format().await?.manifest;
            return Ok(self.rules_among(line, stored, index, key, manifest));
        }
        let rule_entities = self.durable_rule_entities(source, index, key).await?;
        let rule_entities = self.standing_rules(line, key, rule_entities);

        // Each rule's `dialog.rule/source` is read from this line, which
        // is what says the rule is there; only decoding those bytes is
        // cached. Concurrently, because the reads are independent point
        // selects and a head move with N installed rules must not pay N
        // sequential round trips (blocks already in flight join through
        // the env's `Hydrate` flight).
        let rules = try_join_all(rule_entities.into_iter().map(
            |(rule_entity, installed)| async move {
                let source_claims = self
                    .stored_sources(source, &rule_entity)
                    .await
                    .map_err(|e| EvaluationError::Store(format!("rule source lookup: {e:?}")))?;
                Ok::<_, EvaluationError>(
                    self.found_rule(rule_entity, source_bodies(source_claims), true)
                        .map(|found| found.map(|body| (body, installed))),
                )
            },
        ))
        .await?;
        Ok(rules.into_iter().flatten().collect())
    }
}

/// A value held under `dialog.rule/source`, and whether it is stored on a line
/// or a staged layer and not laid on an overlay.
type HeldBody = (Value, bool);

/// A [`HeldBody`] with the entity it is held under.
type HeldSource = (Entity, Value, bool);

/// What an entity holding rule bodies is, over every layer.
struct HeldRule {
    entity: Entity,
    /// The rule of the entity, where a body there is one here.
    rule: Option<Hydrated>,
    /// The rule about syntax of the entity, where a definition there is one.
    /// No query runs it.
    syntax: Option<Box<SyntaxRule>>,
    /// Why each other body there is no rule here.
    refused: Vec<RuleError>,
    /// Each body there of an earlier release that is no rule here, with its
    /// format.
    older: Vec<(u64, Value)>,
}

/// A stored body a rule index names, read: the rule, or the rule's
/// entity and why it is no rule here.
type Found = Result<DeductiveRule, (Entity, RuleError)>;

/// A rule a rule index names, read with how it was installed, or the
/// rule's entity and why it is no rule here.
type Resolved = Result<(DeductiveRule, Installed), (Entity, RuleError)>;

#[dialog_capability::provider]
impl Provider<SelectRules> for QueryEnv<'_> {
    /// Resolve a concept's deductive rules by unioning across layers:
    /// each line is a durable layer (committed `dialog.rule/*`, head-cached),
    /// the overlay is a transient layer (uncommitted `dialog.rule/*`, fresh).
    /// The implicit per-descriptor rule is assembled once on top.
    ///
    /// The resolved rule set is checked against the program analysis
    /// of its dependency closure: an ill-stratified closure fails
    /// here (exactly like [`RuleRegistry::acquire`]), and a concept
    /// on a (stratified) cycle gets the analysis attached so
    /// evaluation runs the semi-naive fixpoint instead of recursing
    /// top-down unboundedly.
    ///
    /// [`RuleRegistry::acquire`]: dialog_query::session::RuleRegistry::acquire
    async fn execute(&self, input: ConceptDescriptor) -> Result<ConceptRules, EvaluationError> {
        let concept = input.this();

        // An assembled rule set depends only on the rule facts of the
        // layers it was resolved from, so while none of those has changed
        // the last one assembled stands: `key` names every layer's rule
        // facts, a line by its rules root and every overlay and staged
        // layer by their hash, so no layer can hold a rule the key does
        // not see, and a write of plain facts leaves it. A query recording
        // what it reads reuses the set as well, and records the rule
        // reads that assembled it as its own.
        let key = self.rule_key();
        let cache = self.kept_rules();
        // The epoch the run this read belongs to began at, or where
        // none noted one, the epoch now, noted before the cache is asked
        // and before a rule set is assembled. Every rule set of the run
        // is without the rules set aside by then: one served only while
        // the epoch stands there, one assembled without those rules and
        // recorded only if it still stands. A run another reader set a
        // rule aside under so never reads one concept's rules with that
        // rule and another's without, which would hide the cycle the
        // rule closes and answer as if the rule derived nothing.
        let under = self
            .shared
            .run()
            .unwrap_or_else(|| cache.as_ref().map_or(0, |cache| cache.learned_epoch()));
        if let Some((bundle, demanded, skipped)) = cache
            .as_ref()
            .and_then(|cache| cache.bundle(&input, &key, under))
        {
            #[cfg(test)]
            {
                let (assembled, assembled_skipped) =
                    self.isolated().assemble_bundle(&input, &key, under).await?;
                // Compared where no reader set a rule aside between the
                // two: one that did changed what the layers assemble.
                let stood = cache
                    .as_ref()
                    .is_none_or(|cache| cache.learned_epoch() == under);
                assert!(
                    !stood || rule_spellings(&bundle) == rule_spellings(&assembled),
                    "a cached rule set must be the one its layers assemble: {:?} and {:?}",
                    rule_spellings(&bundle),
                    rule_spellings(&assembled)
                );
                assert!(
                    !stood
                        || skipped.as_deref().map_or(&[][..], LeftOut::entries)
                            == assembled_skipped.as_slice(),
                    "a cached rule set must leave out what its layers leave out: {:?} and {:?}",
                    skipped,
                    assembled_skipped
                );
            }
            if let Some(demand) = &self.demand {
                demanded.record(demand);
            }
            if let Some(skipped) = &skipped {
                Box::pin(self.report_skipped(skipped)).await;
            }
            return Ok(self.continuing(&concept, bundle));
        }
        let first_read = self.shared.reads().len();
        // Boxed: nearly every read finds the rule set above, and its
        // future holds none of what assembling one takes.
        let (bundle, skipped) = Box::pin(self.assemble_bundle(&input, &key, under)).await?;
        #[cfg(test)]
        if self.sources.is_empty() {
            assembled_alone::note();
        }
        let skipped = LeftOut::of(skipped);
        if let Some(skipped) = &skipped {
            Box::pin(self.report_skipped(skipped)).await;
        }
        if let Some(cache) = cache {
            cache.record_bundle(
                input.clone(),
                key,
                bundle.clone(),
                self.reads_since(first_read),
                skipped,
                under,
            );
        }
        Ok(self.continuing(&concept, bundle))
    }
}

/// How many rule sets a read with no line assembled on this thread, so a
/// test can tell that a second read of one concept in a query assembled
/// none.
#[cfg(test)]
mod assembled_alone {
    use std::cell::Cell;

    thread_local! {
        static COUNT: Cell<usize> = const { Cell::new(0) };
    }

    /// Note one rule set assembled.
    pub(super) fn note() {
        COUNT.with(|count| count.set(count.get() + 1));
    }

    /// The rule sets noted since the last take.
    pub(super) fn take() -> usize {
        COUNT.with(|count| count.replace(0))
    }
}

impl Provider<AsideEpoch> for QueryEnv<'_> {
    /// The epoch of the rules this branch has set aside over cycles its
    /// analysis missed ([`RuleCache::learned_epoch`]): a counter read,
    /// answered at once.
    ///
    /// A read asks as a run of it begins, so the epoch is noted as the
    /// one the run began at: every rule set the run reads from here on
    /// is without the rules set aside by then (see
    /// [`SelectRules`]'s provider).
    ///
    /// [`RuleCache::learned_epoch`]: crate::rules::RuleCache::learned_epoch
    fn execute(&self, _: ()) -> Resume<'_, u64> {
        let epoch = self.aside_epoch();
        self.shared.begin(Some(epoch));
        Resume::now(epoch)
    }
}

/// Whether `relation` is one of dialog's own, which may be answered from what
/// this process knows, as `dialog.rule/quarantined` is, and not from facts
/// whose change can be seen. Those the notation names for a rule are not.
fn is_answered_by_dialog(relation: &CorpusRelation) -> bool {
    let relation = relation.to_string();
    relation.starts_with("dialog.") && !relation.starts_with(NAMESPACE)
}

/// What selects every fact of each of `relations`.
fn reading(
    relations: &BTreeSet<CorpusRelation>,
) -> impl Iterator<Item = Selector<Constrained>> + '_ {
    let relations = relations.iter().cloned();
    relations.map(|relation| Selector::new().the(relation))
}

#[dialog_capability::provider]
impl Provider<Settled> for QueryEnv<'_> {
    async fn execute(
        &self,
        input: Settled,
    ) -> Result<dialog_query::source::Verdict, EvaluationError> {
        #[cfg(any(test, feature = "helpers"))]
        if let (Some(source), Some(concept)) = (self.sources.first(), input.component.first())
            && source.as_view().rule_cache().fails(&input.component)
        {
            return Err(EvaluationError::FixpointDivergence {
                concept: concept.to_string(),
                rounds: 0,
            });
        }
        let (Some(facts), Some(source)) = (self.facts_key(), self.sources.first()) else {
            let kept = self.judged.as_ref();
            return Ok(dialog_query::source::Verdict {
                over: None,
                rules: kept.and_then(|kept| kept.lock().get(&input.component).cloned()),
            });
        };
        let cache = source.as_view().rule_cache();
        let SettledHere {
            over,
            mut kept,
            before,
        } = cache.settled(&facts, &input.component);
        if let Some((at, last)) = before
            && Box::pin(self.still_holds(&at, &facts, &last)).await
        {
            cache.settle(&facts, over, input.component, last.clone());
            kept = Some(last);
        }
        // A query whose reads are recorded takes a verdict with all that may
        // change it, which only what the rules left out read may be.
        if let (Some(last), Some(demand)) = (&kept, &self.demand) {
            match &last.reads {
                Some(reads) => {
                    let format = self.format().await;
                    let manifest = &format
                        .map_err(|e| EvaluationError::Store(format!("the lines' format: {e:?}")))?
                        .manifest;
                    for selector in reading(reads) {
                        demand.record(&selector, manifest);
                    }
                }
                None => kept = None,
            }
        }
        Ok(dialog_query::source::Verdict {
            over: Some(over),
            rules: kept.map(|kept| kept.rules.clone()),
        })
    }
}

#[dialog_capability::provider]
impl Provider<Unsettled> for QueryEnv<'_> {
    /// Kept for `dialog.rule/quarantined` and `dialog.rule/error` to answer,
    /// and said in the read's report, as a rule set aside is. The key is
    /// named only where there is something to note or to take back.
    async fn execute(&self, input: Unsettled) {
        let Unsettled {
            component,
            rules,
            over,
            reads,
        } = input;
        if let (None, Some(kept)) = (over, &self.judged) {
            let _known = kept.lock().insert(component.clone(), rules.clone());
            #[cfg(test)]
            if let (None, Some(source)) = (_known, self.sources.first()) {
                source.as_view().rule_cache().note_judged();
            }
        }
        if let (Some(over), Some(facts)) = (over, self.facts_key())
            && let Some(source) = self.sources.first()
        {
            let cache = source.as_view().rule_cache();
            let rules = rules.clone();
            let reads = reads.filter(|reads| !reads.iter().any(is_answered_by_dialog));
            let plain = reads.as_ref().is_some_and(|reads| self.lays_nothing(reads));
            let kept = Arc::new(Kept {
                rules,
                reads,
                plain,
            });
            let _new = cache.settle(&facts, over, component.clone(), kept);
            #[cfg(test)]
            if _new {
                cache.note_judged();
            }
        }
        let skipped = LeftOut::of(
            rules
                .iter()
                .flat_map(|quarantine| {
                    quarantine.held.iter().map(move |rule| Entry::RuleSkipped {
                        rule: rule.clone(),
                        concludes: quarantine.concept.clone(),
                        reason: RuleError::from(quarantine),
                    })
                })
                .collect(),
        );
        if let Some(source) = self.sources.first() {
            let cache = source.as_view().rule_cache();
            if !rules.is_empty() || cache.unsettled_any() {
                cache.unsettle(self.rule_key(), component, rules);
            }
        }
        if let Some(skipped) = &skipped {
            Box::pin(self.report_skipped(skipped)).await;
        }
    }
}

#[dialog_capability::provider]
impl Provider<PassedOver> for QueryEnv<'_> {
    async fn execute(&self, input: PassedOver) {
        let PassedOver { of, why } = input;
        self.record(Entry::PassedOver { of, why });
    }
}

#[dialog_capability::provider]
impl Provider<SetAside> for QueryEnv<'_> {
    /// Set aside a rule of the cycle `met` names, which a read went
    /// round and the program analysis did not see: the rule
    /// [`ProgramAnalysis::set_aside_over`] chooses among the rule sets
    /// of the cycle's concepts under the rule facts the layers hold.
    /// Kept with those rule sets, so every read from then on leaves the
    /// rule out and reports it, and `dialog.rule/quarantined` and
    /// `dialog.rule/error` answer it, until a rule fact changes.
    ///
    /// Readers and commits meet a cycle together: the first reads after
    /// a start, a commit beside a read. Only one of them chooses. A read
    /// that began before another set a rule aside ran with rule sets
    /// that may hold that rule, so the cycle it met may be broken
    /// already: it sets nothing aside and runs again (`true`), under the
    /// rules now set aside. A rule is chosen only where the epoch of the
    /// rules set aside stands where it stood when the read began
    /// ([`MissedCycle::under`]), so among rule sets that are all without
    /// exactly the rules set aside, and it is set aside only if the
    /// epoch still stands then ([`RuleCache::learn`]). Whatever the
    /// order, the rules set aside are the ones a lone reader sets aside,
    /// one cycle at a time.
    ///
    /// The choice is made over the whole cycle: where another reader's
    /// rule facts took a concept's place in the cache, its rule set is
    /// assembled again rather than left out of the choice.
    ///
    /// `false` where nothing is set aside and nothing changed: a read
    /// with no line keeps no rule sets, and a cycle whose concepts no
    /// installed rule concludes has no rule to set aside.
    ///
    /// [`RuleCache::learn`]: crate::rules::RuleCache::learn
    async fn execute(&self, met: MissedCycle) -> Result<bool, EvaluationError> {
        let MissedCycle { cycle, under } = met;
        let Some(cache) = self
            .sources
            .first()
            .map(|source| source.as_view().rule_cache())
        else {
            return Ok(false);
        };
        if cache.learned_epoch() != under {
            return Ok(true);
        }
        let key = self.rule_key();
        let mut bundles: Vec<ConceptRules> = Vec::new();
        for concept in &cycle {
            let (held, other) = cache.bundles_of(concept, &key);
            bundles.extend(held);
            if let Some(descriptor) = other {
                bundles.push(self.assemble_bundle(&descriptor, &key, under).await?.0);
            }
        }
        let learned = cache.learned(&key);
        let again = match ProgramAnalysis::set_aside_over(&cycle, &bundles, &learned) {
            Some(quarantine) => match cache.learn(key, quarantine, under) {
                Learned::Aside | Learned::Moved => true,
                Learned::Known => false,
            },
            // No rule to choose among rule sets assembled while another
            // reader set one aside is no verdict on the cycle.
            None => cache.learned_epoch() != under,
        };
        Ok(again)
    }
}

impl QueryEnv<'_> {
    /// What `evaluate` finds over this view, where a read in it went round
    /// a cycle the program analysis did not see: a rule of the cycle set
    /// aside ([`SetAside`]) and `evaluate` run again without it, until it
    /// meets no cycle. What a commit evaluates over its rounds (a rule's
    /// body, a read a write succeeds) goes through here, as a query's
    /// select does through its application, so a cycle a peer's rules
    /// close stops no commit: the rule is set aside and reported as a
    /// read reports it. A cycle no rule can be set aside of fails as it
    /// was met.
    ///
    /// A run that met a cycle after another reader set a rule aside sets
    /// nothing aside and runs again, as that reader may have broken the
    /// cycle it met (see [`SetAside`]'s provider): it does not fail
    /// because another got there first.
    ///
    /// The runs end. A run is run again only where the epoch of the
    /// rules set aside moved since it began: this run set a rule aside,
    /// or another reader did meanwhile. The epoch moves only as a rule
    /// not yet aside under its rule facts is set aside, under one set of
    /// rule facts the rules aside only grow, and they are among the
    /// rules the layers hold, so it moves finitely often and each run
    /// again is paid for by one move. (What is set aside under the
    /// oldest rule facts is forgotten once more than a few sets of rule
    /// facts each met a missed cycle, and is then set aside again by the
    /// next read under them: one more move per forgetting.)
    ///
    /// `evaluate` collects what it reads before it returns, so a run that
    /// met the cycle leaves nothing behind it.
    pub(crate) async fn setting_aside<T, F, Fut>(
        &self,
        mut evaluate: F,
    ) -> Result<T, EvaluationError>
    where
        F: FnMut() -> Fut,
        Fut: Future<Output = Result<T, EvaluationError>>,
    {
        // What a run this one is part of noted, noted again as this
        // one ends.
        let outer = self.shared.run();
        let evaluated = loop {
            // Noted before the run reads a rule, as the epoch the run
            // began at: every rule set it reads is without the rules set
            // aside by then.
            let under = self.aside_epoch();
            self.shared.begin(Some(under));
            match evaluate().await {
                Err(EvaluationError::ReadsItself { concept, cycle }) => {
                    let met = MissedCycle {
                        cycle: cycle.clone(),
                        under,
                    };
                    match Provider::<SetAside>::execute(self, met).await {
                        Ok(true) => {}
                        Ok(false) => break Err(EvaluationError::ReadsItself { concept, cycle }),
                        Err(error) => break Err(error),
                    }
                }
                evaluated => break evaluated,
            }
        };
        self.shared.begin(outer);
        evaluated
    }

    /// The epoch of the rules set aside over cycles the analysis missed,
    /// in the first line's rule cache; a read with no line sets none
    /// aside.
    fn aside_epoch(&self) -> u64 {
        self.sources
            .first()
            .map_or(0, |source| source.as_view().rule_cache().learned_epoch())
    }
}

#[dialog_capability::provider]
impl Provider<DerivesRelation> for QueryEnv<'_> {
    /// Whether some rule on any layer derives `input`
    /// ([`derives`](QueryEnv::derives)): the keys `input` is filed under
    /// are looked up once per [`RuleKey`], and the answers kept beside
    /// the rule sets assembled under it. A read of a relation no rule
    /// derives reads no storage to learn so again while the layers' rule
    /// facts are unchanged, and asks for no rules.
    ///
    /// A subscription records those `derives` keys as rule demand, so a rule later installed for the relation,
    /// or for the collection it is an entry of, re-evaluates it.
    async fn execute(&self, input: Reach) -> Result<bool, EvaluationError> {
        let derived = self.derives(&input).await?;
        if let Some(demand) = &self.demand {
            let manifest = &self.format().await?.manifest;
            // The relation's own key, and the key of the collection it is
            // an entry of, so a rule installed later for either wakes the
            // read; a domain half has its key alone.
            let (own, cover) = match &input {
                Reach::Relation(_) => (
                    input.on_entity(),
                    input.half().and_then(|half| half.on_entity()),
                ),
                Reach::Domain { .. } => (input.on_entity(), None),
            };
            for on in own.into_iter().chain(cover) {
                demand.record_rules(&derives_selector(&on), manifest);
            }
        }
        Ok(derived)
    }
}

/// Whether `name`, as a rule graph spells it, is a half of a domain: no
/// relation's own name begins so.
fn collection_half(name: &str) -> bool {
    name.split_once('/')
        .is_some_and(|(_, half)| half.starts_with('_'))
}

/// How many rules a rule index of a line lists at most for the names it
/// lists to be read at once (`QueryEnv::lists`): a leaf or two of a tree.
const LISTED: u64 = 256;

/// The rule graph of a line while a commit asks it about more names.
struct LineGraph {
    at: RulesAt,
    /// Whether it is as the cache of the line keeps it.
    kept: bool,
    graph: Arc<RuleGraph>,
    cache: SharedRuleCache,
}

impl LineGraph {
    /// The graph, to hold more: taken from the cache first, so that it is
    /// not copied where no other reader has it.
    fn more(&mut self) -> &mut RuleGraph {
        if take(&mut self.kept) {
            self.cache.hand_graph(&self.at);
        }
        Arc::make_mut(&mut self.graph)
    }
}

/// Whether one of `layers`, what a commit writes, withdraws the rule held
/// under `rule`.
pub(crate) fn leaves(layers: &[Staged], rule: &Entity) -> bool {
    layers
        .iter()
        .any(|layer| layer.retracts(&source_attr(), rule) || layer.retracts(&derives_attr(), rule))
}

/// The name of the `derives` key a rule concluding into `the` is filed
/// under: a relation's own name, a keyed collection's `domain/_symbol` or
/// `domain/_position`.
fn derives_name(the: &The) -> Option<Cow<'_, str>> {
    match the {
        The::Relation(relation) => Some(Cow::Borrowed(relation.as_str())),
        The::Collection { .. } => collection_name(&Reach::of(the)).map(Cow::Owned),
    }
}

/// The relations `rules` read that may reach a rule
/// ([`ProgramAnalysis::reads_derived`]) and `written` (what they derive
/// themselves) does not hold, each once; whether some rule reads one
/// `written` holds; and whether some rule reads a keyed collection.
fn asked_relations(rules: &[DeductiveRule], written: &HashSet<&str>) -> (Vec<String>, bool, bool) {
    let asked: Cell<Vec<String>> = Cell::new(Vec::new());
    let reads_written = Cell::new(false);
    let reads_collection = Cell::new(false);
    let ask = |name: &str| {
        if written.contains(name) {
            reads_written.set(true);
        } else {
            let mut names = asked.take();
            if !names.iter().any(|known| known == name) {
                names.push(name.to_string());
            }
            asked.set(names);
        }
        false
    };
    for rule in rules {
        ProgramAnalysis::reads_derived(rule, &ask, &|the: &The| match the {
            The::Relation(named) => ask(named.as_str()),
            The::Collection { .. } => {
                reads_collection.set(true);
                false
            }
        });
    }
    (asked.take(), reads_written.get(), reads_collection.get())
}

/// The name of the `derives` key of the keyed collection `reach` is in:
/// `domain/_symbol` or `domain/_position`.
fn collection_name(reach: &Reach) -> Option<String> {
    let on = reach.half()?.on_entity()?;
    derived_relation(&on).map(str::to_string)
}

impl QueryEnv<'_> {
    /// Whether a rule on these layers, or a built-in one, concludes a
    /// fact inside `reach`: what every read, analysis and commit asks
    /// before it reads a relation's rules.
    ///
    /// - A relation: a rule filed under its own key, or under the key of
    ///   the keyed collection it is an entry of.
    /// - A domain half: a rule filed under the collection's key.
    ///
    /// Asks [`derives_key`](Self::derives_key) of those keys alone, so
    /// what it fetches does not grow with the rules held. Two keys are
    /// asked at once, so that they share the round trips where they lie in
    /// two leaves, and a yes from either answers, whether or not the other
    /// could be read. A yes known in memory asks nothing of the collection's
    /// key. Any other waits for the lookup already on its way: whoever is
    /// told yes reads the rules of both keys next ([`derives_keys`]), and a
    /// lookup dropped here would drop what it has asked of every line, to be
    /// asked for again. It records no demand: a caller whose answer depends
    /// on it records the keys.
    pub(crate) async fn derives(&self, reach: &Reach) -> Result<bool, EvaluationError> {
        let cover = collection_name(reach);
        let Reach::Relation(relation) = reach else {
            return match cover {
                Some(name) => self.derives_key(&name).await,
                None => Ok(false),
            };
        };
        let Some(cover) = cover else {
            return self.derives_key(relation.as_str()).await;
        };
        self.approach_derives(relation.as_str(), &cover).await?;
        let mut own = pin!(self.derives_key(relation.as_str()));
        if let Poll::Ready(own) = poll!(own.as_mut()) {
            return Ok(own? || self.derives_key(&cover).await?);
        }
        match join(own, self.derives_key(&cover)).await {
            (Ok(true), _) | (_, Ok(true)) => Ok(true),
            (own, cover) => Ok(own? || cover?),
        }
    }

    /// Read what the lookups of `own` and `cover` have in common, before
    /// they are made at once: the nodes of the first line's tree above
    /// where the two keys part. Each lookup would otherwise read them for
    /// itself, a read of local storage a node. The lookups go on from there,
    /// so this adds no round trip. Nothing is read where memory answers one
    /// of the two.
    async fn approach_derives(&self, own: &str, cover: &str) -> Result<(), EvaluationError> {
        if self.given_derivations().is_some() {
            return Ok(());
        }
        let Some(source) = self.sources.first() else {
            return Ok(());
        };
        let key = self.rule_key();
        let cache = source.as_view().rule_cache();
        let mut selectors = Vec::with_capacity(2);
        for name in [own, cover] {
            if is_gathered(name)
                || is_queried(name)
                || builtin_derived().contains(name)
                || cache.derives(&key, name).is_some()
            {
                return Ok(());
            }
            let Ok(on) = format!("on:{name}").parse::<Entity>() else {
                return Ok(());
            };
            let selector = derives_selector(&on);
            if self.held_in_memory(&selector) {
                return Ok(());
            }
            selectors.push(selector);
        }
        let (Some(cover), Some(own)) = (selectors.pop(), selectors.pop()) else {
            return Ok(());
        };
        let reads: &dyn TreeEnv = self.env;
        crate::Select::from_view(source.as_view(), own)
            .read_shared_route(cover, reads)
            .await
            .map_err(|error| EvaluationError::Store(format!("derives index lookup: {error:?}")))
    }

    /// Read what minting a revision under `origin` takes of the one the first
    /// line is at: its record, and what its context says of `origin`. A commit
    /// that writes anything reads them once it knows that it does; what fails
    /// here fails there.
    pub(crate) fn read_parent(&self, origin: Origin) -> Resume<'_, ()> {
        Resume::later(async move {
            let Some(source) = self.sources.first() else {
                return;
            };
            let source = source.as_view();
            let Some(parent) = source.revision() else {
                return;
            };
            let history = source.history(self.env);
            let version = parent.version();
            // A head minted before the region existed has its whole context
            // read: not for a commit that may write nothing.
            let context = async {
                if parent.region {
                    let version = Version::new(origin, parent.edition.successor());
                    let (contexts, subject) = (source.contexts(), source.subject());
                    let store = self.env;
                    let history = || source.history(store);
                    let _ = successor(
                        Some(parent),
                        version,
                        source.dropped(),
                        &contexts,
                        &subject,
                        &store,
                        history,
                    )
                    .await;
                }
            };
            let _ = join(history.revision_record(&version), context).await;
        })
    }

    /// The names of the `derives` keys rules are filed under, where the
    /// verdict this environment reads for was given them
    /// ([`deriving`](Self::deriving)).
    fn given_derivations(&self) -> Option<&HashSet<String>> {
        self.verdict.as_ref()?.derived.as_deref()
    }

    /// Whether a layer rules are read from that is held in memory has a
    /// claim `selector` matches.
    fn held_in_memory(&self, selector: &Selector<Constrained>) -> bool {
        self.overlays()
            .any(|overlay| !overlay.scan(selector).is_empty())
            || self
                .rule_layers()
                .any(|layer| !layer.scan(selector).is_empty())
    }

    /// Whether a `dialog.rule/derives` claim on any layer rules are read
    /// from, or a built-in rule, names the key `on:<name>`: `name` is a
    /// relation (`l/title`), or a keyed collection's half of its domain
    /// (`l/_symbol`, `l/_position`), and no other key is asked.
    ///
    /// Answered from the first line's rule cache where it was asked over
    /// layers holding the same rule facts ([`RuleKey`]), whether the
    /// answer was yes or no, so asking again touches no storage until a
    /// rule changes on some layer. Otherwise one point read of the value
    /// index per line, all at once.
    pub(crate) async fn derives_key(&self, name: &str) -> Result<bool, EvaluationError> {
        // Read by the rule whose step concludes it alone.
        if is_gathered(name) {
            return Ok(true);
        }
        if let Some(derived) = self.given_derivations() {
            return Ok(derived.contains(name));
        }
        if builtin_derived().contains(name) {
            return Ok(true);
        }
        let key = self.rule_key();
        let cache = self.kept_rules();
        if let Some(derived) = cache.as_ref().and_then(|cache| cache.derives(&key, name)) {
            #[cfg(test)]
            assert_eq!(
                derived,
                self.look_up_derives(name).await?,
                "a kept answer for `{name}` must be the one its layers give"
            );
            return Ok(derived);
        }
        let derived = self.look_up_derives(name).await?;
        if let Some(cache) = cache {
            cache.record_derives(key, name, derived);
        }
        Ok(derived)
    }

    /// [`derives_key`](Self::derives_key), read from the layers
    /// [`resolve_rules`](Self::resolve_rules) reads: the query's own
    /// changes, the staged layers, each line's session overlay and the
    /// stack's memory layers, which are in memory, and then each line's
    /// committed tree. It hints nothing to be fetched ahead, as
    /// [`durable_rule_entities`](Self::durable_rule_entities) does: a
    /// question about one key fetches that key's path alone.
    async fn look_up_derives(&self, name: &str) -> Result<bool, EvaluationError> {
        let Ok(on) = format!("on:{name}").parse::<Entity>() else {
            return Ok(false);
        };
        let selector = derives_selector(&on);
        if self.held_in_memory(&selector) {
            return Ok(true);
        }
        // What a query concludes is by the rules laid over it alone.
        if is_queried(name) {
            return Ok(false);
        }
        let answers = of_each(&self.sources, |line, source| {
            self.line_derives(line, source, &on, selector.clone())
        })
        .await;
        // In the lines' order: a line that names the key answers for the
        // ones after it, whether or not those could be read.
        for answer in answers {
            if answer? {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Whether the committed tree of the line `line` holds a claim
    /// `selector`, of the rules deriving `on`, matches, of a rule that
    /// stands there.
    async fn line_derives(
        &self,
        line: usize,
        source: &Source,
        on: &Entity,
        selector: Selector<Constrained>,
    ) -> Result<bool, EvaluationError> {
        if let Some(stored) = self.stored_rules(line) {
            let listed = stored.deriving.get(on).into_iter().flatten();
            return Ok(listed.into_iter().any(|(rule, _)| self.stands(line, rule)));
        }
        let failed = |error: DialogCorpusError| {
            EvaluationError::Store(format!("derives index lookup: {error:?}"))
        };
        // A verdict judges a read that fails (`rule_rows`), which takes
        // the rows whole; any other reader stops at the first rule that stands.
        let mut rows = match self.verdict {
            Some(_) => {
                let rows = self.rule_rows(source, selector).await;
                stream::iter(rows.map_err(failed)?.into_iter().map(Ok)).left_stream()
            }
            None => select_from_source(source, self.env, selector)
                .await
                .map_err(failed)?
                .right_stream(),
        };
        while let Some(row) = rows.try_next().await.map_err(failed)? {
            match row.to_owned() {
                Ok(claim) if self.stands(line, &claim.of) => return Ok(true),
                Ok(_) => {}
                Err(DialogCorpusError::CorruptEntry(reason)) => {
                    dialog_corpus::pass_over(row.key(), reason);
                }
                Err(error) => return Err(failed(error)),
            }
        }
        Ok(false)
    }

    /// What `ask` returns once every key it asks about is answered by
    /// [`derives_key`](Self::derives_key). `ask` is handed the question
    /// and may ask it any number of times; it runs again whenever it
    /// asked about a key not looked up yet, so only the keys it asks
    /// about are read. It must have no effect but what it returns.
    async fn asking_derives<T>(
        &self,
        ask: impl Fn(&dyn Fn(&str) -> bool) -> T,
    ) -> Result<T, EvaluationError> {
        // A verdict given what rules derive knows every answer.
        if let Some(derived) = self.given_derivations() {
            return Ok(ask(&|name: &str| {
                derived.contains(name) || is_gathered(name)
            }));
        }
        let mut known: HashMap<String, bool> = HashMap::new();
        loop {
            let (answer, unknown) = {
                let unknown = RefCell::new(BTreeSet::new());
                let answer = ask(&|name: &str| {
                    known.get(name).copied().unwrap_or_else(|| {
                        unknown.borrow_mut().insert(name.to_string());
                        false
                    })
                });
                (answer, unknown.into_inner())
            };
            if unknown.is_empty() {
                return Ok(answer);
            }
            known.extend(
                try_join_all(unknown.into_iter().map(|name| async move {
                    let derived = self.derives_key(&name).await?;
                    Ok::<_, EvaluationError>((name, derived))
                }))
                .await?,
            );
        }
    }

    /// The rule set of `input` assembled from the layers: resolved, its
    /// closure analyzed, the rules the analysis sets aside left out, and
    /// the analysis attached when the concept is recursive.
    ///
    /// `key` names the rule facts it is assembled under, and so which
    /// rules set aside over missed cycles it is without: the key the
    /// caller records or compares it under, not one named afresh here,
    /// which a commit carrying the rules root forward meanwhile would
    /// name otherwise.
    ///
    /// `at` is the epoch of the rules set aside so that it is assembled
    /// at: the one the run it is assembled for began at, so it is without
    /// the rules set aside by then and holds one set aside since.
    async fn assemble_bundle(
        &self,
        input: &ConceptDescriptor,
        key: &RuleKey,
        at: u64,
    ) -> Result<(ConceptRules, Vec<Entry>), EvaluationError> {
        // Plan cache rides a line (peers share content-addressed plans;
        // any line's cache is correct). The overlay-only query has no
        // line, so it falls back to the one its caller keeps, or to a
        // private cache.
        let plan_cache = self
            .sources
            .first()
            .map(|source| source.as_view().plan_cache())
            .or_else(|| self.plans.clone())
            .unwrap_or_default();
        let mut skipped = Vec::new();
        let (bundle, every) = self
            .resolve_bundles(input, plan_cache, &mut skipped)
            .await?;
        // The analysis draws its graph over the rules of every type.
        let whole = every.as_deref().unwrap_or(&bundle);
        let program = match concludes_a_query(input) {
            false => self.program_of(input, whole).await?,
            // Nothing reads what a query concludes, so it is on no cycle, and
            // each read of its body is analysed as it is made. What the walk
            // adds is which of them are made together: where that is not at
            // hand it is not waited for, and the body is read at once.
            true => match Box::pin(self.program_of(input, whole)).now_or_never() {
                Some(program) => program?,
                None => return Ok((bundle, skipped)),
            },
        };
        let node = program.root();
        let sources = program.sources();
        let analysis = program.analysis();
        analysis.check_from(&node, input)?;
        // A read of a relation on a cycle evaluates the cycle's rules of
        // every type, which the analysis leaves one type of and none
        // (`QuarantineReason::TypedRecursion`), and reads their answers
        // through its own type: the cycle's rules are evaluated
        // together, and a read under another type than the cycle's must
        // still see what the cycle derives through rules declaring none.
        let bundle = match every {
            Some(every) if analysis.is_recursive(&node) => *every,
            _ => bundle,
        };
        for quarantine in analysis.quarantined() {
            skipped.extend(quarantine.held.iter().map(|rule| Entry::RuleSkipped {
                rule: rule.clone(),
                concludes: quarantine.concept.clone(),
                reason: RuleError::from(quarantine),
            }));
        }
        let bundle = bundle.without(analysis.quarantined());
        // Off a cycle, what one source gives together is read together.
        let bundle = match analysis.is_recursive(&node) {
            true => bundle,
            false => bundle.reading_together(&|field| {
                let read = ProgramAnalysis::node(&ConceptDescriptor::of_attribute(field));
                let source = sources.get(&read)?;
                (!analysis.is_recursive(&read)).then(|| source.clone())
            }),
        };
        // The rules set aside as reads went round cycles through them
        // that the analysis did not see.
        let learned = self.learned_at(key, at);
        for quarantine in &learned {
            let held = bundle
                .installed()
                .iter()
                .any(|rule| rule.compiled_identity().as_ref() == Some(&quarantine.rule));
            if held {
                skipped.extend(quarantine.held.iter().map(|rule| Entry::RuleSkipped {
                    rule: rule.clone(),
                    concludes: quarantine.concept.clone(),
                    reason: RuleError::reads_itself(quarantine),
                }));
            }
        }
        let bundle = bundle.without(&learned);
        let bundle = if analysis.is_recursive(&node) {
            bundle.with_recursion(analysis)
        } else {
            bundle
        };
        Ok((bundle, skipped))
    }

    /// The typed recursion ([`TypedCycle::caused`]) that the rules
    /// `written` cause of a relation of `roots`, if they cause one, and
    /// the rule of them that does: the first, taken in the order of their
    /// identities, to cause one over those before it. Each before it is
    /// accepted without it, and it is refused with them, so it is one that
    /// was written and that matters, however many heads it has and
    /// whether it types the cycle, closes it, or derives what a rule of it
    /// waited for. One commit and the commits it might be split into get
    /// one verdict, since what is in force after them is the same.
    ///
    /// `roots` are the relations typed twice with every rule of `written`
    /// taken. The rule is looked for only where the whole is refused, by
    /// halves: one that causes a typed recursion causes it whatever is
    /// taken after it. `whole` is the program with all of `written` taken.
    ///
    /// A rule held already that reads leave out of a cycle typed twice
    /// counts for nothing: it answers nothing, whoever wrote it, so what
    /// it would type or close with the rules written is typed or closed by
    /// none of them.
    async fn recursion_caused(
        &self,
        written: &Written,
        roots: &[ConceptDescriptor],
        whole: &Program,
    ) -> Result<Option<(Entity, RuleError)>, EvaluationError> {
        let program = async |taken: usize, roots: &[ConceptDescriptor]| {
            let taking = self.clone().judging(written, taken);
            Box::pin(taking.program_from(roots)).await
        };
        let mut most = written.0.len();
        let held = program(0, roots).await?;
        let aside = held.typing_twice();
        let before = held.without(&aside).typed_cycles();
        let Some(mut reason) = TypedCycle::caused(&whole.without(&aside).typed_cycles(), &before)
        else {
            return Ok(None);
        };
        // Walked from all that `whole` holds: a rule may be reached there
        // only through one written, and be in force without it.
        let every: Vec<ConceptDescriptor> = whole
            .entries
            .iter()
            .map(|(_, descriptor, _)| descriptor.clone())
            .collect();
        let held = program(0, &every).await?;
        let beside = Program::idle_causing(&held, whole, written);
        let mut least = 0;
        while most - least > 1 {
            let taken = least + (most - least) / 2;
            let cycles = program(taken, roots).await?.without(&aside).typed_cycles();
            match TypedCycle::caused(&cycles, &before) {
                Some(earlier) => (most, reason) = (taken, earlier),
                None => least = taken,
            }
        }
        // Nothing written causes nothing: some rule was taken.
        Ok(most
            .checked_sub(1)
            .and_then(|position| written.0.get(position))
            .map(|rule| {
                let refused = RuleError::typed_recursion(rule, reason).refused_beside(beside);
                (rule.this(), refused)
            }))
    }

    /// Refuse nothing, or the rule of `rules` that a commit staging
    /// `layers` over the lines of this environment is refused for: one
    /// causing a relation on a cycle of rules to be typed twice
    /// ([`recursion_caused`](Self::recursion_caused)), one closing a cycle
    /// through an absence test, or over which a rule asks of its cycle what
    /// the rows do not keep ([`cycle_closed`](Self::cycle_closed)), or one
    /// new here that reads would leave out of a cycle typed twice already
    /// ([`left_out_at_once`](Self::left_out_at_once)). `waiting` are the
    /// rules here that wait for a relation ([`awaiting`](Self::awaiting)),
    /// which writing `rules` may put in force.
    pub(crate) async fn commits_recursion(
        self,
        layers: Vec<Staged>,
        rules: Vec<DeductiveRule>,
        waiting: &[DeductiveRule],
    ) -> Result<Option<(Entity, RuleError)>, EvaluationError> {
        let roots = self.recursion_roots(&rules, waiting).await?;
        if roots.is_empty() {
            return Ok(None);
        }
        let written = Written::from_iter(rules);
        let staged = self.with_layers(layers);
        let after = staged.clone().judging(&written, written.0.len());
        let program = after.program_from(&roots).await?;
        // Beneath, only the relations typed twice are asked about, from
        // themselves: a cycle there need not be reachable from a rule the
        // commit writes.
        let cycles = program.typed_cycles();
        let typed_twice = program.roots_of(&cycles);
        if !typed_twice.is_empty() {
            let caused = staged.recursion_caused(&written, &typed_twice, &program);
            if let Some(caused) = caused.await? {
                return Ok(Some(caused));
            }
        }
        if let Some(closed) = staged.cycle_closed(&written, &program).await? {
            return Ok(Some(closed));
        }
        match typed_twice.is_empty() {
            true => Ok(None),
            false => staged.left_out_at_once(&written, program).await,
        }
    }

    /// The rule of `written` over which `whole`, the rules in force once they
    /// are committed, has a cycle through an absence test that the rules held
    /// leave nothing aside over ([`QuarantineReason::Cycle`]), if it has one:
    /// the first, taken in the order of their identities, from which on it
    /// does. Where the cycle puts a value deeper each time round
    /// ([`ProgramAnalysis::deepening`]), the error says that. Else, where a
    /// rule asks of a relation on it what its rows do not keep
    /// ([`QuarantineReason::Unkept`]), it says that: the rule that asks, or
    /// the one that makes the cycle a rule held asks it of. One question
    /// answers all three, so a commit with more than one of them is told of
    /// the same one however its rules are ordered.
    ///
    /// Every read would set a rule aside over it that answered before, or one
    /// written, so nothing that answers in full is refused. The cycle may go
    /// through rules held that are aside already, as a rule closing one with
    /// them would answer no more than they do. What is broken without
    /// anything written refuses no commit, nor does writing a rule of it
    /// again.
    async fn cycle_closed(
        &self,
        written: &Written,
        whole: &Program,
    ) -> Result<Option<(Entity, RuleError)>, EvaluationError> {
        if whole.clone().analysis().quarantined().is_empty() {
            return Ok(None);
        }
        // Walked from all that `whole` holds, as a rule may be reached there
        // only through one written.
        let every: Vec<ConceptDescriptor> = whole
            .entries
            .iter()
            .map(|(_, descriptor, _)| descriptor.clone())
            .collect();
        let program = async |taken: usize| {
            let taking = self.clone().judging(written, taken);
            Box::pin(taking.program_from(&every)).await
        };
        let held = program(0).await?.analysis();
        // One rule may be rewritten another way with more rules in force, and
        // is the same by what it is held under.
        let left_in = |quarantine: &Quarantine| {
            !held.quarantined().iter().any(|held| {
                held.rule == quarantine.rule
                    || held.concept == quarantine.concept
                        && held.held.iter().any(|rule| quarantine.held.contains(rule))
            })
        };
        let closed = |program: &Program| {
            let analysis = program.clone().analysis();
            let aside = analysis.quarantined().iter();
            let anew: Vec<Quarantine> = aside.filter(|it| left_in(it)).cloned().collect();
            if anew.is_empty() {
                return None;
            }
            let mut deepening = program.deepening().into_iter();
            let deeper =
                deepening.find(|found| anew.iter().any(|aside| found.rules.contains(&aside.rule)));
            if let Some(deeper) = deeper {
                return Some(Closed::Deepens(deeper));
            }
            let asks =
                |aside: &&Quarantine| matches!(aside.reason, QuarantineReason::Unkept { .. });
            let least = |one: &&Quarantine, other: &&Quarantine| one.rule.cmp(&other.rule);
            if let Some(asks) = anew.iter().filter(asks).min_by(least) {
                return Some(Closed::Asks(asks.clone()));
            }
            anew.iter()
                .filter_map(|aside| match &aside.reason {
                    QuarantineReason::Cycle { cycle, tested } => Some((cycle, &aside.rule, tested)),
                    // The rows a read made say that one, and no rule does.
                    QuarantineReason::TypedRecursion { .. }
                    | QuarantineReason::Unkept { .. }
                    | QuarantineReason::Unsettled { .. } => None,
                })
                .min_by(|one, other| (one.0, one.1).cmp(&(other.0, other.1)))
                .map(|(cycle, _, tested)| Closed::Tests(cycle.clone(), tested.clone()))
        };
        let Some(mut found) = closed(whole) else {
            return Ok(None);
        };
        let (mut least, mut most) = (0, written.0.len());
        while most - least > 1 {
            let taken = least + (most - least) / 2;
            match closed(&program(taken).await?) {
                Some(earlier) => (most, found) = (taken, earlier),
                None => least = taken,
            }
        }
        let rule = most.checked_sub(1).and_then(|at| written.0.get(at));
        Ok(rule.map(|rule| {
            let reason = match found {
                Closed::Deepens(deepening) => {
                    let by = whole.held_of(&deepening.rules, written);
                    RuleError::deepens(rule, deepening, by)
                }
                Closed::Asks(aside) => RuleError::unkept(rule, &aside),
                Closed::Tests(cycle, tested) => RuleError::closes(rule, cycle, tested),
            };
            (rule.this(), reason)
        }))
    }

    /// The rule of `written` that every read of `program`, the rules in
    /// force once they are committed, would leave out over a cycle typed
    /// twice, with why: the first by identity. The cycle was typed twice
    /// without it, by a peer's rules, and the rules kept are those
    /// installed before it, so it would not answer.
    ///
    /// Not one installed here already: the commit does not bring it, and a
    /// document saved again is not refused for what arrived since.
    async fn left_out_at_once(
        &self,
        written: &Written,
        program: Program,
    ) -> Result<Option<(Entity, RuleError)>, EvaluationError> {
        let concepts: BTreeMap<Entity, ConceptDescriptor> = program
            .entries
            .iter()
            .map(|(node, descriptor, _)| (node.clone(), descriptor.clone()))
            .collect();
        let analysis = program.analysis();
        for rule in written.0.iter() {
            let this = rule.this();
            let aside = analysis.quarantined().iter().find(|aside| {
                matches!(aside.reason, QuarantineReason::TypedRecursion { .. })
                    && aside.held.contains(&this)
            });
            let Some(aside) = aside else {
                continue;
            };
            let keys = concepts.get(&aside.concept).map(derives_keys);
            if !self.lists_under(&this, &keys.unwrap_or_default()).await? {
                let reason = RuleError::typed_recursion(rule, aside.reason.clone());
                return Ok(Some((this, reason)));
            }
        }
        Ok(None)
    }

    /// Whether `rule` is held here already, whatever is staged over it: a
    /// line or a session layer lists it as deriving what it concludes.
    pub(crate) async fn holds_rule(&self, rule: &DeductiveRule) -> Result<bool, EvaluationError> {
        let keys: Vec<Entity> = (rule.conclusion().with().iter())
            .flat_map(|(_, field)| derives_keys(&ConceptDescriptor::of_attribute(field)))
            .collect();
        self.lists_under(&rule.this(), &keys).await
    }

    /// Whether a line or a session layer lists `rule` as deriving one of
    /// `keys`, whatever is staged over them. Asked of relations whose
    /// rules were read already, so it reads what is held.
    async fn lists_under(&self, rule: &Entity, keys: &[Entity]) -> Result<bool, EvaluationError> {
        for key in keys {
            let selector = Index::Deriving.selector(key);
            let laid = self
                .overlays()
                .any(|overlay| rule_entities(overlay.scan(&selector)).contains(rule));
            if laid {
                return Ok(true);
            }
            for source in &self.sources {
                let listed = self
                    .durable_rule_entities(source, Index::Deriving, key)
                    .await?;
                if listed.iter().any(|(known, _)| known == rule) {
                    return Ok(true);
                }
            }
        }
        Ok(false)
    }

    /// Every rule-discovery read noted since `first`: what an entry
    /// assembled since then was read from.
    fn reads_since(&self, first: usize) -> Vec<RuleRead> {
        self.shared
            .reads()
            .get(first..)
            .map(<[_]>::to_vec)
            .unwrap_or_default()
    }

    /// This environment, reading through `near` what this replica holds, for
    /// what no answer needs: it says nowhere what it leaves out, and what it
    /// reads is no demand.
    pub(crate) fn nearby<'n>(&self, near: &'n Nearby<'n>) -> QueryEnv<'n>
    where
        Self: 'n,
    {
        let QueryEnv {
            sources,
            layered,
            overlay,
            layers,
            format,
            only,
            verdict,
            own,
            plans,
            ages,
            ..
        } = self.clone();
        QueryEnv {
            sources,
            layered,
            overlay,
            layers,
            format,
            demand: None,
            reporting: false,
            shared: Report::default(),
            fixpoint: None,
            only,
            ahead: Arc::default(),
            memo: Memo::default(),
            own,
            plans,
            verdict,
            judged: None,
            ages,
            env: near,
        }
    }

    /// What the reads of this environment left out so far.
    pub(crate) fn left_out(&self) -> Vec<Entry> {
        self.shared.entries()
    }

    /// Report what the reads of this environment left out for a value past a
    /// limit, now that they ended: each rule, and each limit, that left out a
    /// row every other premise takes. One such row says it, so the rest are
    /// not asked about.
    ///
    /// Asked at the end, as the premises that follow the one that makes the
    /// value are not asked about the row before, and of what this replica
    /// holds alone: the answer needs none of it, and what only explains it is
    /// worth no round trip. A row whose premises lie in a block that is not
    /// here is not reported.
    pub(crate) async fn settle_left_out(&self) {
        let rows = take(&mut *self.shared.unmade());
        if !rows.is_empty() {
            let missing = Box::pin(self.ask_left_out(rows, |_| true, 0)).await;
            self.shared.miss(&missing);
        }
    }

    /// [`settle_left_out`](Self::settle_left_out) of the rows `rule` itself
    /// left out, for a firing that writes only the matches that `counts`.
    pub(crate) async fn settle_left_out_of(
        &self,
        rule: &InductiveRule,
        counts: impl Fn(&Match) -> bool + ConditionalSync,
    ) {
        let unmade = take(&mut *self.shared.unmade());
        if unmade.is_empty() {
            return;
        }
        let rule = rule.this();
        let (own, theirs): (Vec<_>, Vec<_>) = unmade
            .into_iter()
            .partition(|kind| **kind.rows[0].rules() == *slice::from_ref(&rule));
        self.shared.unmade().extend(theirs);
        if !own.is_empty() {
            let missing = Box::pin(self.ask_left_out(own, counts, 0)).await;
            self.shared.miss(&missing);
        }
    }

    /// The rows the reads of this environment left out for a value past a
    /// limit, found as [`settle_left_out`](Self::settle_left_out) finds them,
    /// with the things they are about.
    pub(crate) async fn missing_rows(&self) -> Missing {
        let rows = take(&mut *self.shared.unmade());
        match rows.is_empty() {
            true => Missing::default(),
            false => Box::pin(self.ask_left_out(rows, |_| true, Things::KEPT)).await,
        }
    }

    /// The things that rows were about which a join over the query's own
    /// premises left out for a value past a limit: each one a row held, and
    /// where the rows held none, no more than `most` of those they would be
    /// about, as far as what this replica holds says. What else was left out
    /// is forgotten.
    pub(crate) async fn doubtful_things(&self, most: usize) -> BTreeSet<Entity> {
        let mut rows = take(&mut *self.shared.unmade());
        rows.retain(|kind| kind.rows[0].rules().is_empty());
        let (known, unknown): (Vec<_>, Vec<_>) = rows
            .into_iter()
            .partition(|kind| kind.rows[0].thing().is_some());
        let known = known.into_iter().flat_map(|kind| kind.rows);
        let mut things: BTreeSet<Entity> = known.filter_map(|row| row.thing().cloned()).collect();
        if !unknown.is_empty() {
            let missing = Box::pin(self.ask_left_out(unknown, |_| true, most)).await;
            things.extend(missing.things().cloned());
        }
        things
    }

    /// Which of the rows of `kinds` are missing, about no more than `most`
    /// things each by name. Rows left out alike are asked about by one read.
    async fn ask_left_out(
        &self,
        kinds: Vec<Alike>,
        counts: impl Fn(&Match) -> bool + ConditionalSync,
        most: usize,
    ) -> Missing {
        let near = Nearby(self.env);
        let asking = &self.nearby(&near);
        let mut missing = Missing::default();
        for kind in &kinds {
            let mut things = Things::default();
            asking.missing(kind, &counts, most, &mut things).await;
            missing.add(&kind.rows[0], things);
        }
        missing
    }

    /// Add to `things` what the missing ones of the rows of `kind`, in a body
    /// one of whose rows `counts`, are about.
    async fn missing<Counts>(&self, kind: &Alike, counts: &Counts, most: usize, things: &mut Things)
    where
        Counts: Fn(&Match) -> bool + ConditionalSync,
    {
        let rows = &kind.rows;
        match rows[0].question() {
            Question::Refused => return,
            Question::Missing => {
                for row in rows {
                    if things.is_full() {
                        return;
                    }
                    if counts(&row.held()) {
                        things.add(row.thing().cloned(), most);
                    }
                }
            }
            Question::Asked(plan) => {
                let found = self.found(&plan, rows, counts, most, things).await;
                // One row whose premises are not here hides the others.
                if found.is_err() && rows.len() > 1 {
                    for row in rows.iter().take(ALONE) {
                        let row = slice::from_ref(row);
                        let _ = self.found(&plan, row, counts, most, things).await;
                    }
                }
            }
        }
        if kind.more && !things.is_empty() {
            things.add(None, most);
        }
    }

    /// Add to `things` what the rows that `plan` answers for `rows` are about.
    async fn found<Counts>(
        &self,
        plan: &Conjunction,
        rows: &[unmade::LeftOut],
        counts: &Counts,
        most: usize,
        things: &mut Things,
    ) -> Result<(), EvaluationError>
    where
        Counts: Fn(&Match) -> bool + ConditionalSync,
    {
        let held: Vec<_> = rows.iter().map(|row| Ok(row.held())).collect();
        let found = plan.clone().evaluate(stream::iter(held), self);
        let mut found = pin!(found);
        while !things.is_full()
            && let Some(row) = found.try_next().await?
        {
            if counts(&row) {
                things.add(rows[0].about(&row), most);
            }
        }
        Ok(())
    }

    /// This environment with nothing recording its reads: what a test
    /// assembles afresh, to compare with what a cache served, without
    /// that work joining the demand or the reads of what is served.
    #[cfg(test)]
    pub(crate) fn isolated(&self) -> Self {
        let mut isolated = self.clone();
        isolated.demand = None;
        isolated.reporting = false;
        isolated.shared = Report::default();
        isolated.ahead = Arc::default();
        isolated
    }
}

/// The rules of `bundle` by identity, in an order that does not depend
/// on how they were installed: what two assemblies of one rule set agree
/// on. A rule is named by its content address, the hash of its canonical
/// spelling, so fresh local names do not tell two assemblies apart; a
/// rule without one (an implicit rule) by the concept it concludes.
#[cfg(test)]
fn rule_spellings(bundle: &ConceptRules) -> Vec<String> {
    let mut spellings: Vec<String> = bundle
        .rules()
        .map(|rule| match rule.compiled_identity() {
            Some(entity) => entity.to_string(),
            None => format!("implicit {}", rule.conclusion().this()),
        })
        .collect();
    spellings.sort();
    spellings
}

/// The entity of the attribute concept of `field`'s relation read
/// plainly, with no listed domain: what a concept's derived fields are
/// keyed by.
fn relation_concept(field: &ConceptFieldDescriptor) -> Entity {
    ConceptDescriptor::of_attribute(&ConceptFieldDescriptor::required(
        field.descriptor().clone().plain(),
    ))
    .this()
}

/// The `dialog.rule/quarantined` attribute, compared on every select.
static QUARANTINED: LazyLock<CorpusRelation> = LazyLock::new(quarantined_attr);

/// The `dialog.rule/invalid` attribute, compared on every select.
static INVALID: LazyLock<CorpusRelation> = LazyLock::new(invalid_attr);

/// The `dialog.rule/error` attribute, compared on every select.
static ERROR: LazyLock<CorpusRelation> = LazyLock::new(error_attr);

/// The `dialog.source/invalid` attribute, compared on every select.
static SOURCE_INVALID: LazyLock<CorpusRelation> = LazyLock::new(source_invalid_attr);

/// The `dialog.fact/held-nowhere` attribute, compared on every select.
static HELD_NOWHERE: LazyLock<CorpusRelation> = LazyLock::new(held_nowhere_attr);

/// The `dialog.rule/dormant` attribute, compared on every select.
static DORMANT: LazyLock<CorpusRelation> = LazyLock::new(dormant_attr);

/// The `dialog.rule/warning` attribute, compared on every select.
static WARNING: LazyLock<CorpusRelation> = LazyLock::new(warning_attr);

/// The `dialog.rule/bypassed` attribute, compared on every select.
static BYPASSED: LazyLock<CorpusRelation> = LazyLock::new(bypassed_attr);

/// What a report says of `source` when it is a layer that does not read.
pub(crate) fn layer_unread(source: &Source) -> Option<Entry> {
    match source.unread()? {
        DialogCorpusError::UnreadLayer {
            layer,
            tree,
            reason,
        } => Some(Entry::LayerUnread {
            layer,
            tree,
            reason,
        }),
        _ => None,
    }
}

/// Whether `the` is answered over the rules every layer holds, and nothing
/// stored under it is read.
fn is_report(the: &CorpusRelation) -> bool {
    [
        &QUARANTINED,
        &INVALID,
        &ERROR,
        &SOURCE_INVALID,
        &HELD_NOWHERE,
        &WARNING,
        &BYPASSED,
        &DORMANT,
    ]
    .iter()
    .any(|report| *the == ***report)
}

impl<'a> QueryEnv<'a> {
    /// The rule facts of the layers this query reads rules from.
    fn rule_key(&self) -> RuleKey {
        let held = |(index, rules): (usize, Option<Blake3Hash>)| Some((index, rules?));
        RuleKey {
            lines: self
                .sources
                .iter()
                .map(|source| {
                    let source = source.as_view();
                    source.rule_cache().rules_root(source.root())
                })
                .collect(),
            overlays: self
                .overlays()
                .map(Ephemeral::rules)
                .enumerate()
                .filter_map(held)
                .collect(),
            staged: self
                .rule_layers()
                .map(Staged::rules)
                .enumerate()
                .filter_map(held)
                .collect(),
            only: self.only.clone(),
            earlier: self.earlier(),
        }
    }

    /// The rows of a report ([`is_report`]). It is said of the rules every
    /// layer holds that reads. One that does not is said beside the rows
    /// ([`Entry::LayerUnread`]), which alone would say that nothing is wrong
    /// there. It fails nothing: a peer can point a layer at a tree nobody
    /// holds, and that must not take away the reports on every other layer.
    async fn select_report(
        &self,
        input: Selector<Constrained>,
    ) -> Result<FactStream<'a>, DialogCorpusError> {
        for entry in self.sources.iter().filter_map(layer_unread) {
            self.record(entry);
        }
        match input.attribute() {
            Some(the) if *the == *QUARANTINED => self.select_quarantined(input).await,
            Some(the) if *the == *INVALID => self.select_invalid(input).await,
            Some(the) if *the == *ERROR => self.select_error(input).await,
            Some(the) if *the == *SOURCE_INVALID => self.select_source_invalid(input).await,
            Some(the) if *the == *HELD_NOWHERE => self.select_held_nowhere(input).await,
            Some(the) if *the == *WARNING => self.select_warning(input).await,
            Some(the) if *the == *BYPASSED => self.select_bypassed(input).await,
            _ => self.select_dormant(input).await,
        }
    }

    /// Whether this query's own overlay, the branch's metadata and what the
    /// caller laid over it, holds no fact of `relations` and hides none.
    fn lays_nothing(&self, relations: &BTreeSet<CorpusRelation>) -> bool {
        let mut selectors = reading(relations);
        self.overlay.hides_nothing()
            && selectors.all(|selector| self.overlay.scan(&selector).is_empty())
    }

    /// Whether what was found over the facts of `before` holds over those of
    /// `now`, the ones this query reads: whether no rule changed, and no fact of
    /// a relation it rests on ([`Kept::reads`]). `false` also where that cannot be told.
    async fn still_holds(&self, before: &FactsKey, now: &FactsKey, kept: &Kept) -> bool {
        let Some(reads) = &kept.reads else {
            return false;
        };
        if before.lines.len() != now.lines.len() || before.overlays.len() != now.overlays.len() {
            return false;
        }
        // An overlay a poll reads as it stood when the poll began remembers
        // none of its instants, which the line it was taken of does.
        let touched = |(index, source): (usize, &Source)| {
            let (from, to) = (&before.overlays[index], &now.overlays[index]);
            self.line_overlay(index).touched_since(from, reads)
                && source.overlay().touched_between(from, to, reads)
        };
        if !(kept.plain && self.lays_nothing(reads)) || self.sources.iter().enumerate().any(touched)
        {
            return false;
        }
        let Ok(format) = self.format().await else {
            return false;
        };
        for (index, (source, line)) in self.sources.iter().zip(&format.lines).enumerate() {
            let (from, to) = (&before.lines[index], &now.lines[index]);
            if from == to {
                continue;
            }
            // A line that a commit moved may be known to hold the rules it
            // did. One that a pull moved is not, so its rules are compared.
            let same = before.rules.lines[index] == now.rules.lines[index];
            let rules = [
                Selector::new().the_starting_with(RULE_FACTS),
                Selector::new().the(transient_attr()),
            ];
            let rules = rules.into_iter().filter(|_| !same);
            let mut cover = KeyRanges::default();
            for selector in reading(reads).chain(rules) {
                cover.insert(selector_range(&selector, &line.manifest));
            }
            let cover = [&cover];
            let at = |root: &Option<[u8; 32]>| match root {
                Some(root) => CorpusIndex::at(source.as_view().subject(), Blake3Hash::from(*root)),
                None => CorpusIndex::empty_in(source.as_view().subject()),
            };
            let (from, to) = (at(from), at(to));
            // Through the one object the other differences read by, so that
            // the tree's is compiled once.
            let env: &dyn TreeEnv = self.env;
            let changes = from.differentiate_covered(&to, &cover, &env, &env);
            let mut changes = Box::pin(changes);
            if !matches!(changes.try_next().await, Ok(None)) {
                return false;
            }
        }
        true
    }

    /// All that this query reads, rules and facts, where that can be named in
    /// full. Not for a query through a stack's layers, or beside staged writes.
    /// A session overlay read in place of the first line's, as a poll reads
    /// the one it took when it began, is named by its own revision.
    fn facts_key(&self) -> Option<FactsKey> {
        // A subscription names its one line as no layer.
        let beside = self.layered.as_deref().is_some_and(|layered| {
            !layered.memories.is_empty()
                || layered.names.iter().any(Option::is_some)
                || !layered.channels.is_empty()
                || !layered.unshared.is_empty()
                || layered.earlier.is_some()
        });
        let plain = !beside && self.layers.is_empty();
        plain.then(|| FactsKey {
            rules: self.rule_key(),
            lines: self
                .sources
                .iter()
                .map(|source| source.as_view().root())
                .collect(),
            overlays: self.overlays().map(Ephemeral::revision).collect(),
        })
    }

    /// `dialog.rule/quarantined` rows: one per rule the program analysis
    /// sets aside, of the rule and valued with the concept whose cycle
    /// it closed, narrowed by the selector's entity and value. Nothing
    /// stored under the attribute is read: the rows are the analysis's,
    /// answered over every rule the layers hold.
    async fn select_quarantined(
        &self,
        input: Selector<Constrained>,
    ) -> Result<FactStream<'a>, DialogCorpusError> {
        let quarantined = self
            .quarantined()
            .await
            .map_err(|error| DialogCorpusError::Storage(format!("quarantine: {error}")))?;
        let rows: Vec<Fact> = quarantined
            .into_iter()
            .chain(self.learned())
            .chain(self.unsettled())
            .flat_map(|Quarantine { held, concept, .. }| {
                held.into_iter().map(move |rule| Fact {
                    the: QUARANTINED.clone(),
                    of: rule,
                    is: Value::Entity(concept.clone()),
                })
            })
            .filter(|row| {
                input.entity().is_none_or(|of| *of == row.of)
                    && input.value().is_none_or(|is| *is == row.is)
            })
            .collect();
        Ok(Box::pin(stream::iter(
            rows.into_iter().map(|row| Ok(row.into())),
        )))
    }

    /// `dialog.rule/invalid` rows: one per stored rule body the layers
    /// hold and this release does not read, of the rule's entity and
    /// valued with why (see [`invalid_reason`]), narrowed by the
    /// selector's entity and value. Nothing stored under the attribute
    /// is read. Such a rule is left out of every evaluation, and this is
    /// where an application learns that it was, and why.
    async fn select_invalid(
        &self,
        input: Selector<Constrained>,
    ) -> Result<FactStream<'a>, DialogCorpusError> {
        let bodies = self
            .rule_bodies_held(None)
            .await
            .map_err(|error| DialogCorpusError::Storage(format!("invalid rules: {error}")))?;
        // A variable a refusal names is said as its author wrote it.
        let said = try_join_all(self.held_rules(bodies).into_iter().map(
            |HeldRule {
                 entity,
                 syntax,
                 mut refused,
                 older,
                 ..
             }| async move {
                refused.extend(self.misindexed_boxed(syntax.as_deref()).await?);
                let refused = self.said_together(&entity, refused).await?;
                Ok::<_, EvaluationError>((entity, refused, older))
            },
        ))
        .await
        .map_err(|error| DialogCorpusError::Storage(format!("invalid rules: {error}")))?;
        let mut rows: Vec<Fact> = Vec::new();
        for (entity, refused, older) in said {
            if input.entity().is_some_and(|of| *of != entity) {
                continue;
            }
            for error in refused {
                let Some(reason) = error.invalid_reason() else {
                    continue;
                };
                let reasons = match error.older() {
                    Some(_) => self.said_of(&entity, &error, &older),
                    None => vec![reason],
                };
                for reason in reasons {
                    let row = Fact {
                        the: INVALID.clone(),
                        is: Value::String(reason),
                        of: entity.clone(),
                    };
                    if input.value().is_none_or(|is| *is == row.is) {
                        rows.push(row);
                    }
                }
            }
        }
        rows.sort_by(|a, b| a.of.cmp(&b.of));
        Ok(Box::pin(stream::iter(
            rows.into_iter().map(|row| Ok(row.into())),
        )))
    }

    /// `dialog.rule/error` rows: one per rule the layers hold and this
    /// release does not evaluate, of the rule's entity and valued with
    /// the diagnostic: every stored body that is no rule here, for its
    /// own reason, and every rule the program analysis sets aside, as a
    /// cycle. Narrowed by the selector's entity and value. Nothing stored
    /// under the attribute is read.
    async fn select_error(
        &self,
        input: Selector<Constrained>,
    ) -> Result<FactStream<'a>, DialogCorpusError> {
        let errors = self
            .rule_errors(input.entity())
            .await
            .map_err(|error| DialogCorpusError::Storage(format!("rule errors: {error}")))?;
        #[cfg(test)]
        if let Some(of) = input.entity().filter(|_| self.compares()) {
            let judged = judged::take();
            let every = Box::pin(self.isolated().rule_errors(None)).await;
            judged::set(judged);
            let every = every.expect("the rules one of which was read are read");
            assert_eq!(
                errors,
                (every.into_iter().filter(|(rule, _)| rule == of)).collect::<Vec<_>>(),
                "what is said of one rule must be what is said of it among all"
            );
        }
        let rows: Vec<Fact> = errors
            .into_iter()
            .map(|(rule, said)| Fact {
                the: ERROR.clone(),
                of: rule,
                is: Value::String(said),
            })
            .filter(|row| {
                input.entity().is_none_or(|of| *of == row.of)
                    && input.value().is_none_or(|is| *is == row.is)
            })
            .collect();
        Ok(Box::pin(stream::iter(
            rows.into_iter().map(|row| Ok(row.into())),
        )))
    }

    /// `dialog.rule/dormant` rows: one per effect the layers hold whose
    /// trigger's claim is revoked, of the rule's entity and valued with
    /// the trigger, narrowed by the selector's entity and value. Nothing
    /// stored under the attribute is read (see [`dormant`](Self::dormant)).
    async fn select_dormant(
        &self,
        input: Selector<Constrained>,
    ) -> Result<FactStream<'a>, DialogCorpusError> {
        let dormant = self
            .dormant()
            .await
            .map_err(|error| DialogCorpusError::Storage(format!("dormant effects: {error}")))?;
        let rows: Vec<Fact> = dormant
            .into_iter()
            .map(|(rule, trigger)| Fact {
                the: DORMANT.clone(),
                of: rule,
                is: Value::Symbol(trigger),
            })
            .filter(|row| {
                input.entity().is_none_or(|of| *of == row.of)
                    && input.value().is_none_or(|is| *is == row.is)
            })
            .collect();
        Ok(Box::pin(stream::iter(
            rows.into_iter().map(|row| Ok(row.into())),
        )))
    }

    /// `dialog.rule/warning` rows: one per thing to say of a rule the layers
    /// hold and this release reads, of the rule's entity and valued with what, narrowed
    /// by the selector's entity and value. Nothing stored under the attribute
    /// is read (see [`warnings`](Self::warnings)).
    async fn select_warning(
        &self,
        input: Selector<Constrained>,
    ) -> Result<FactStream<'a>, DialogCorpusError> {
        let warnings = self
            .warnings()
            .await
            .map_err(|error| DialogCorpusError::Storage(format!("rule warnings: {error}")))?;
        let rows: Vec<Fact> = warnings
            .into_iter()
            .map(|(rule, why)| Fact {
                the: WARNING.clone(),
                of: rule,
                is: Value::String(why.to_string()),
            })
            .filter(|row| {
                input.entity().is_none_or(|of| *of == row.of)
                    && input.value().is_none_or(|is| *is == row.is)
            })
            .collect();
        Ok(Box::pin(stream::iter(
            rows.into_iter().map(|row| Ok(row.into())),
        )))
    }

    /// Every rule the layers hold that says something its author all but
    /// certainly did not mean, with what, sorted by rule: a `coalesce` with no
    /// value to fall back to, or an `unless` asking for a value that is none of
    /// the type it reads, or of any type the relation is declared with on the
    /// primary. The rule is evaluated as it says. The
    /// declarations are read for the relations such an `unless` names alone,
    /// so a branch whose rules hold none reads nothing.
    pub(crate) async fn warnings(&self) -> Result<Vec<(Entity, Warning)>, EvaluationError> {
        let bodies = self.rule_bodies_held(None).await?;
        let mut warnings: Vec<(Entity, Warning)> = Vec::new();
        let mut undecided = Vec::new();
        for HeldRule { entity, rule, .. } in self.held_rules(bodies) {
            let analysis = match &rule {
                Some(Hydrated::Deductive(rule)) => rule.analysis(),
                Some(Hydrated::Inductive(rule)) => rule.analysis(),
                Some(Hydrated::Syntax(_)) | None => continue,
            };
            for fallback in analysis.empty_fallbacks() {
                warnings.push((entity.clone(), Warning::EmptyFallback(fallback)));
            }
            for read in analysis.negated_constants() {
                match read.misread() {
                    Some(why) => warnings.push((entity.clone(), Warning::Mistyped(why))),
                    None => undecided.push((entity.clone(), read)),
                }
            }
        }
        // Each relation's declarations are read once, and all together.
        let named: BTreeSet<String> = undecided
            .iter()
            .map(|(_, read)| read.the.to_string())
            .collect();
        let declared: BTreeMap<String, Vec<Option<dialog_query::Type>>> =
            try_join_all(named.into_iter().map(|the| async move {
                let kinds = self.declared_types(&the).await?;
                Ok::<_, EvaluationError>((the, kinds))
            }))
            .await?
            .into_iter()
            .collect();
        for (entity, read) in undecided {
            let kinds = declared.get(&read.the.to_string());
            if let Some(why) = kinds.and_then(|kinds| read.undeclared(kinds)) {
                warnings.push((entity, Warning::Mistyped(why)));
            }
        }
        // A rule that says one thing of two reads says it once.
        warnings.sort_by_cached_key(|(rule, why)| (rule.clone(), why.to_string()));
        warnings.dedup();
        Ok(warnings)
    }

    /// `dialog.rule/bypassed` rows: one per record that is stored whole under a
    /// relation a rule puts together from facts of the record's subject
    /// ([`DeductiveRule::records`]), of the rule's entity and valued with that
    /// subject, narrowed by the selector's entity and value. Nothing stored
    /// under the attribute is read. A branch with no such rule reads its rules
    /// alone, and the relations of the others are read together.
    async fn select_bypassed(
        &self,
        input: Selector<Constrained>,
    ) -> Result<FactStream<'a>, DialogCorpusError> {
        let failed = |error: EvaluationError| {
            DialogCorpusError::Storage(format!("records beside rules: {error}"))
        };
        let bodies = self
            .rule_bodies_held(input.entity())
            .await
            .map_err(failed)?;
        let mut rules: BTreeMap<CorpusRelation, BTreeSet<Entity>> = BTreeMap::new();
        for HeldRule { entity, rule, .. } in self.held_rules(bodies) {
            let Some(Hydrated::Deductive(rule)) = rule else {
                continue;
            };
            for the in rule.records() {
                if let Ok(the) = the.to_string().parse::<CorpusRelation>() {
                    rules.entry(the).or_default().insert(entity.clone());
                }
            }
        }
        let input = &input;
        let each = rules.iter().flat_map(|(the, rules)| {
            self.sources.iter().map(move |source| {
                let stored = Selector::new().the(the.clone());
                let stored = match input.value() {
                    Some(Value::Entity(of)) => stored.of(of.clone()),
                    _ => stored,
                };
                async move {
                    let stored = self.select_declared(source, stored).await?;
                    Ok::<_, DialogCorpusError>((rules, stored))
                }
            })
        });
        let mut rows: BTreeSet<(Entity, Entity)> = BTreeSet::new();
        for (rules, stored) in try_join_all(each).await? {
            let records = stored
                .iter()
                .filter(|fact| matches!(&fact.is, Value::Composite(held) if held.is_map()));
            for record in records {
                rows.extend(rules.iter().map(|rule| (rule.clone(), record.of.clone())));
            }
        }
        let rows: Vec<Fact> = rows
            .into_iter()
            .map(|(rule, of)| Fact {
                the: BYPASSED.clone(),
                of: rule,
                is: Value::Entity(of),
            })
            .filter(|row| {
                input.entity().is_none_or(|of| *of == row.of)
                    && input.value().is_none_or(|is| *is == row.is)
            })
            .collect();
        Ok(Box::pin(stream::iter(
            rows.into_iter().map(|row| Ok(row.into())),
        )))
    }

    /// The type of each declaration of `identifier` the primary holds, `None`
    /// for one of any value. One that does not decode counts for nothing.
    async fn declared_types(
        &self,
        identifier: &str,
    ) -> Result<Vec<Option<dialog_query::Type>>, EvaluationError> {
        let Some(primary) = self.sources.first() else {
            return Ok(Vec::new());
        };
        Ok(self
            .declarations(primary, identifier)
            .await
            .map_err(|error| EvaluationError::Store(format!("{error:?}")))?
            .into_iter()
            .map(|declared| declared.attribute.content_type())
            .collect())
    }

    /// The declarations under `identifier` `source` holds that decode.
    async fn declarations(
        &self,
        source: &Source,
        identifier: &str,
    ) -> Result<Vec<DecodedDeclaration>, DialogCorpusError> {
        let named = Selector::new()
            .the(identifier_attr())
            .is(Value::String(identifier.to_string()));
        let named = self.select_declared(source, named).await?;
        let read = try_join_all(named.into_iter().map(|fact| async move {
            let held = self
                .select_declared(source, Selector::new().of(fact.of.clone()))
                .await?;
            let facts = held
                .iter()
                .filter(|held| ATTRIBUTE_STORAGE.contains(&held.the.as_str()))
                .map(|held| (&held.the, &held.is));
            Ok::<_, DialogCorpusError>(Declaration::read(&fact.of, facts).ok())
        }))
        .await?;
        Ok(read.into_iter().flatten().collect())
    }

    /// Every effect the layers hold that is dormant, with its trigger,
    /// sorted by rule: an inductive rule whose body fires on an
    /// identifier the primary holds revoked (`dialog.attribute/revoked`)
    /// with no declaration under it standing, as commit-time dispatch
    /// skips it. An effect that needs two commands is listed with each
    /// that is revoked. A revocation that names no identifier, and a
    /// declaration that does not decode, count for nothing, as dispatch
    /// counts them; a rule told by its decoded body alone, never by the
    /// `dialog.rule/trigger` index fact beside it, which a peer may have
    /// written. A branch holding no revocation reads one empty range.
    pub(crate) async fn dormant(&self) -> Result<Vec<(Entity, CorpusRelation)>, EvaluationError> {
        let Some(primary) = self.sources.first() else {
            return Ok(Vec::new());
        };
        let store = |error: DialogCorpusError| EvaluationError::Store(format!("{error:?}"));
        let mut revoked: BTreeSet<String> = BTreeSet::new();
        for fact in self
            .select_declared(primary, Selector::new().the(revoked_attr()))
            .await
            .map_err(store)?
        {
            if let Ok(identifier) = revocation(&fact.is) {
                revoked.insert(identifier.to_string());
            }
        }
        // Each identifier is judged on its own, and all are read together.
        let judged = try_join_all(revoked.into_iter().map(|identifier| async move {
            let declared = self.declarations(primary, &identifier).await?;
            Ok::<_, DialogCorpusError>(declared.is_empty().then_some(identifier))
        }))
        .await
        .map_err(store)?;
        let sleeping: BTreeSet<String> = judged.into_iter().flatten().collect();
        if sleeping.is_empty() {
            return Ok(Vec::new());
        }
        let mut dormant: Vec<(Entity, CorpusRelation)> = Vec::new();
        let bodies = self.rule_bodies_held(None).await?;
        for HeldRule { entity, rule, .. } in self.held_rules(bodies) {
            let Some(Hydrated::Inductive(rule)) = rule else {
                continue;
            };
            // Read as dispatch reads it (`trigger_identifier`), so the
            // two agree on every effect.
            for trigger in rule.triggers() {
                if let Some(identifier) = trigger_identifier(trigger)
                    && sleeping.contains(&identifier)
                    && let Ok(trigger) = trigger.parse::<CorpusRelation>()
                {
                    dormant.push((entity.clone(), trigger));
                }
            }
        }
        dormant.sort_by(|a, b| a.0.cmp(&b.0));
        Ok(dormant)
    }

    /// The facts `selector` reads of `source`'s committed tree: what
    /// dormancy and a warning read of revocations and declarations. They
    /// decide what is said of rules, which are other entities than theirs,
    /// so they are recorded as what decided the read: a subscription
    /// evaluates anew when one arrives or goes.
    async fn select_declared(
        &self,
        source: &Source,
        selector: Selector<Constrained>,
    ) -> Result<Vec<Fact>, DialogCorpusError> {
        let manifest = self.format().await?.manifest.clone();
        self.record_demand(&selector, &manifest);
        if let Some(demand) = &self.demand {
            demand.record_judged(&selector, &manifest);
        }
        let rows = select_from_source(source, self.env, selector)
            .await?
            .try_collect::<Vec<_>>()
            .await?;
        Ok(rows
            .into_iter()
            .filter_map(|row| row.to_owned().ok())
            .collect())
    }

    /// Every rule the layers hold that this release does not evaluate,
    /// with why, sorted by rule: each stored body that is no rule here
    /// (judged once and remembered, see [`judged`](Self::judged)), one
    /// beside a rule that is evaluated among them ([`RuleError::Beside`]),
    /// and each rule the program analysis sets aside for closing a cycle.
    ///
    /// What the upgrade does with a body of an earlier release is worked out
    /// here, where it is said, and by no other read: it rewrites the body.
    /// Of the rule `of` alone, where it names one: that reads its own bodies,
    /// and the rules a read of what it concludes reaches, and no other.
    pub(crate) async fn rule_errors(
        &self,
        of: Option<&Entity>,
    ) -> Result<Vec<(Entity, String)>, EvaluationError> {
        let bodies = match of {
            Some(_) => self.rule_bodies_held(of).await?,
            // Read together: neither read says what the other asks for.
            None => {
                try_join(self.read_every_rule(), self.rule_bodies_held(None))
                    .await?
                    .1
            }
        };
        let held = self.held_rules(bodies);
        let alone: Vec<DeductiveRule> = (held.iter())
            .filter(|_| of.is_some())
            .filter_map(|held| match &held.rule {
                Some(Hydrated::Deductive(rule)) => Some(rule.clone()),
                _ => None,
            })
            .collect();
        // What is said of one rule waits for nothing another's reads find.
        let said = try_join_all(held.into_iter().map(
            |HeldRule {
                 entity,
                 rule,
                 syntax,
                 mut refused,
                 older,
             }| async move {
                refused.extend(self.misindexed_boxed(syntax.as_deref()).await?);
                let mut errors = self.said_together(&entity, refused).await?;
                match rule {
                    Some(Hydrated::Deductive(rule)) => {
                        errors.extend(self.out_of_force(&rule).await?);
                    }
                    Some(Hydrated::Inductive(rule)) => {
                        let unmet = self.unmet_boxed(rule.needs()).await?;
                        errors.extend(unmet.map(|relation| RuleError::Needs { relation }));
                    }
                    Some(Hydrated::Syntax(_)) | None => {}
                }
                let asked = of.is_none_or(|of| *of == entity);
                let said: Vec<String> = errors
                    .into_iter()
                    .flat_map(|error| match asked {
                        true => self.said_of(&entity, &error, &older),
                        false => vec![error.to_string()],
                    })
                    .collect();
                Ok::<_, EvaluationError>((entity, said))
            },
        ))
        .await?;
        let mut errors: Vec<(Entity, String)> = said
            .into_iter()
            .flat_map(|(entity, errors)| {
                errors.into_iter().map(move |error| (entity.clone(), error))
            })
            .collect();
        let quarantined = match of {
            Some(_) => self.quarantined_among(alone).await?,
            None => self.quarantined().await?,
        };
        for quarantine in quarantined {
            for rule in &quarantine.held {
                errors.push((rule.clone(), RuleError::from(&quarantine).to_string()));
            }
        }
        for quarantine in self.learned() {
            for rule in &quarantine.held {
                errors.push((
                    rule.clone(),
                    RuleError::reads_itself(&quarantine).to_string(),
                ));
            }
        }
        for quarantine in self.unsettled() {
            for rule in &quarantine.held {
                errors.push((rule.clone(), RuleError::from(&quarantine).to_string()));
            }
        }
        errors.retain(|(rule, _)| of.is_none_or(|of| of == rule));
        errors.sort_by(|a, b| a.0.cmp(&b.0));
        Ok(errors)
    }

    /// Every rule the last read of a recursion left out, as it does not end
    /// with it ([`Unsettled`]), over the rule facts the layers hold.
    fn unsettled(&self) -> Vec<Quarantine> {
        match self.sources.first() {
            Some(source) if source.as_view().rule_cache().unsettled_any() => {
                source.as_view().rule_cache().unsettled(&self.rule_key())
            }
            _ => Vec::new(),
        }
    }

    /// Every rule set aside because a read went round a cycle through it
    /// that the program analysis did not see ([`SetAside`]), over the
    /// rule facts the layers hold. The key is named only where some rule
    /// was set aside so.
    fn learned(&self) -> Vec<Quarantine> {
        match self.sources.first() {
            Some(source) if source.as_view().rule_cache().learned_any() => {
                source.as_view().rule_cache().learned(&self.rule_key())
            }
            _ => Vec::new(),
        }
    }

    /// [`learned`](Self::learned), over the rule facts `key` names, as
    /// it stood at the epoch `at`.
    fn learned_at(&self, key: &RuleKey, at: u64) -> Vec<Quarantine> {
        match self.sources.first() {
            Some(source) if source.as_view().rule_cache().learned_any() => {
                source.as_view().rule_cache().learned_at(key, at)
            }
            _ => Vec::new(),
        }
    }

    /// The rules [`quarantined`](Self::quarantined) sets aside, by name.
    pub(crate) async fn set_aside(&self) -> Result<BTreeSet<Entity>, EvaluationError> {
        let aside = self.quarantined().await?.into_iter();
        Ok(aside.map(|quarantine| quarantine.rule).collect())
    }

    /// Every rule the program analysis sets aside, over every deductive
    /// rule the layers hold, sorted by rule and concept. Kept per rule
    /// key like an assembled rule set, and recorded as rule demand, so
    /// a subscription re-evaluates when a rule is installed or retracted.
    /// The lines are recorded here, as what is kept replays the rule reads
    /// and not where each durable layer was read.
    async fn quarantined(&self) -> Result<Vec<Quarantine>, EvaluationError> {
        let manifest = &self.format().await?.manifest;
        // The report covers every layer, one declared later included.
        if let Some(demand) = &self.demand {
            demand.record_layer(None, manifest);
        }
        for index in 0..self.sources.len() {
            self.record_line(index, manifest);
        }
        let key = self.rule_key();
        let cache = self
            .sources
            .first()
            .map(|source| source.as_view().rule_cache());
        if let Some((quarantined, demanded)) =
            cache.as_ref().and_then(|cache| cache.quarantined(&key))
        {
            #[cfg(test)]
            assert_eq!(
                quarantined,
                self.isolated().assemble_quarantined().await?,
                "the rules a cache sets aside must be the ones its layers set aside"
            );
            if let Some(demand) = &self.demand {
                demanded.record(demand);
            }
            return Ok(quarantined);
        }
        let first_read = self.shared.reads().len();
        let quarantined = self.assemble_quarantined().await?;
        if let Some(cache) = cache {
            cache.record_quarantined(key, quarantined.clone(), self.reads_since(first_read));
        }
        Ok(quarantined)
    }

    /// Every rule the program analysis sets aside, assembled from the
    /// layers.
    async fn assemble_quarantined(&self) -> Result<Vec<Quarantine>, EvaluationError> {
        // Each attribute some rule concludes roots an analysis, which says
        // which of the rules concluding that attribute a read of it leaves
        // out. A read of another attribute may meet the same rules on a
        // cycle that no read of this one goes round (a keyed collection's
        // rules, which a read of one of its entries by relation runs none
        // of), and says nothing of what this one answers.
        let (_, every) = try_join(self.read_every_rule(), self.every_rule()).await?;
        self.quarantined_among(every).await
    }

    /// What the program analysis of each relation `rules` conclude sets aside
    /// of the rules concluding it.
    async fn quarantined_among(
        &self,
        rules: Vec<DeductiveRule>,
    ) -> Result<Vec<Quarantine>, EvaluationError> {
        let mut seen: HashSet<Entity> = HashSet::new();
        let mut concluded: Vec<ConceptDescriptor> = Vec::new();
        for rule in rules {
            for (_, field) in rule.conclusion().with().iter() {
                let descriptor = ConceptDescriptor::of_attribute(field);
                if seen.insert(descriptor.this()) {
                    concluded.push(descriptor);
                }
            }
        }
        // The analysis reads premises and never plans.
        let plan_cache = PlanCache::default();
        // Every attribute is analysed whatever another's analysis says, so
        // they are read together, and taken in their order.
        let analyses = try_join_all(concluded.iter().map(|descriptor| {
            let plan_cache = plan_cache.clone();
            async move {
                let (bundle, every) = self
                    .resolve_bundles(descriptor, plan_cache, &mut Vec::new())
                    .await?;
                self.program_analysis(descriptor, every.as_deref().unwrap_or(&bundle))
                    .await
            }
        }))
        .await?;
        let mut quarantined: Vec<Quarantine> = Vec::new();
        for (descriptor, analysis) in concluded.iter().zip(analyses) {
            let root = ProgramAnalysis::node(descriptor);
            for quarantine in analysis.quarantined() {
                if quarantine.concept == root && !quarantined.contains(quarantine) {
                    quarantined.push(quarantine.clone());
                }
            }
        }
        quarantined.sort_by(|a, b| (&a.rule, &a.concept).cmp(&(&b.rule, &b.concept)));
        Ok(quarantined)
    }

    /// Every deductive rule the layers hold, once each: each line's
    /// committed rules and session overlay, the staged layers and the
    /// per-query changes. A body under an entity it does not hash to is
    /// inert, as at resolution.
    async fn every_rule(&self) -> Result<Vec<DeductiveRule>, EvaluationError> {
        let bodies = self.rule_bodies_held(None).await?;
        // Inductive rules share the attribute and are no deductive rule;
        // a body that is no rule is inert.
        let rules = self.held_rules(bodies).into_iter();
        Ok(rules
            .filter_map(|held| match held.rule {
                Some(Hydrated::Deductive(rule)) => Some(rule),
                _ => None,
            })
            .collect())
    }

    /// `bodies` ([`rule_bodies_held`](Self::rule_bodies_held)) by the
    /// entity they stand under, in the order first met: the entity's rule,
    /// and why each other body there is none, each reason once.
    fn held_rules(&self, bodies: Vec<HeldSource>) -> Vec<HeldRule> {
        let mut places: HashMap<Entity, usize> = HashMap::new();
        let mut held_there: Vec<(Entity, Vec<HeldBody>)> = Vec::new();
        for (entity, source, held) in bodies {
            let at = *places.entry(entity.clone()).or_insert_with(|| {
                held_there.push((entity, Vec::new()));
                held_there.len() - 1
            });
            held_there[at].1.push((source, held));
        }
        held_there
            .into_iter()
            .map(|(entity, mut bodies)| {
                bodies.sort_by_cached_key(|(body, held)| (body.to_bytes(), *held));
                bodies.dedup();
                let mut rule = None;
                let mut syntax = None;
                let mut refused: Vec<RuleError> = Vec::new();
                let mut older = Vec::new();
                for (body, held) in bodies {
                    match self.stored_judged(&entity, &body, held) {
                        Ok(Hydrated::Syntax(found)) => {
                            syntax.get_or_insert(found);
                        }
                        Ok(found) => {
                            rule.get_or_insert(found);
                        }
                        Err(error) => {
                            older.extend(error.older().map(|format| (format, body)));
                            if !refused.contains(&error) {
                                refused.push(error);
                            }
                        }
                    }
                }
                if rule.is_some() || syntax.is_some() {
                    for error in &mut refused {
                        if !error.of_own_body() {
                            *error = RuleError::Beside {
                                reason: Box::new(error.clone()),
                            };
                        }
                    }
                }
                HeldRule {
                    entity,
                    rule,
                    syntax,
                    refused,
                    older,
                }
            })
            .collect()
    }

    /// How the index facts beside `syntax`, a rule about syntax, differ from
    /// what it says: one read by its entity. Boxed and asked only of such a
    /// rule, as [`said_boxed`](Self::said_boxed) is of an error.
    async fn misindexed_boxed(
        &self,
        syntax: Option<&SyntaxRule>,
    ) -> Result<Option<RuleError>, EvaluationError> {
        let Some(rule) = syntax else {
            return Ok(None);
        };
        let facts = self.held_facts(Selector::new().of(rule.entity().clone()));
        let facts = Box::pin(facts).await?;
        let facts = facts.iter().map(|fact| (&fact.the, &fact.is));
        Ok(misindexed(rule, facts))
    }

    /// Every value the layers hold under `dialog.rule/source`, by the entity it is
    /// stored under: each line's committed rules and session overlay,
    /// the session layers, the staged layers but a channel's, and the
    /// per-query changes. An entity a later
    /// layer also holds appears once per layer, the line's first.
    /// Each is told by whether it is stored: on a line or a staged layer,
    /// where a rule concluding a relation only the notation lays is no
    /// rule ([`stored`]), and not laid on an overlay.
    ///
    /// A rule no layer holds a fact of that finds it ([`finding_attrs`]) is
    /// uninstalled: its body stays to be read, and is no rule held. A body that
    /// is no rule of its entity is held whatever is stored beside it, so that a
    /// report says it.
    ///
    /// Each line is recorded, so a subscription re-evaluates when a durable
    /// layer is read at another tree.
    ///
    /// Those of the entity `of` alone, where it names one.
    async fn rule_bodies_held(
        &self,
        of: Option<&Entity>,
    ) -> Result<Vec<HeldSource>, EvaluationError> {
        let source = source_attr();
        let selectors: Vec<_> = once(source.clone())
            .chain(finding_attrs())
            .map(|the| match of {
                Some(of) => Selector::new().the(the).of(of.clone()),
                None => Selector::new().the(the),
            })
            .collect();
        let manifest = &self.format().await?.manifest;
        let mut bodies: Vec<HeldSource> = Vec::new();
        let mut found: HashSet<Entity> = HashSet::new();
        // The report covers every layer, one declared later included.
        if let Some(demand) = &self.demand {
            demand.record_layer(None, manifest);
        }
        let mut take = |facts: Vec<Fact>, held: bool| {
            for fact in facts {
                match fact.the == source {
                    true => bodies.push((fact.of, fact.is, held)),
                    false => {
                        found.insert(fact.of);
                    }
                }
            }
        };
        let scanned = |layer: &dyn Fn(&Selector<Constrained>) -> Vec<Fact>| -> Vec<Fact> {
            selectors.iter().flat_map(layer).collect()
        };
        // The lines are read together and taken in their order, as
        // [`gather_rules`](Self::gather_rules) does.
        let lines = of_each(&self.sources, |_, source| {
            try_join_all((selectors.iter()).map(|asked| self.select_tree(source, asked.clone())))
        })
        .await;
        for (index, line) in lines.into_iter().enumerate() {
            self.record_line(index, manifest);
            let line =
                line.map_err(|e| EvaluationError::Store(format!("rule source scan: {e:?}")))?;
            take(line.into_iter().flatten().collect(), true);
            for asked in &selectors {
                self.read_rules(asked, manifest);
            }
            let overlay = self.line_overlay(index);
            take(scanned(&|asked| overlay.scan(asked)), false);
        }
        // The session layers, which rules run from as they do from the
        // lines ([`resolve_rules`](Self::resolve_rules)).
        for (_, memory) in self.memories() {
            take(scanned(&|asked| memory.scan(asked)), false);
        }
        for layer in self.rule_layers() {
            take(scanned(&|asked| layer.scan(asked)), true);
        }
        take(scanned(&|asked| self.overlay.scan(asked)), false);
        bodies.retain(|(rule, body, _)| {
            found.contains(rule)
                || (self.judged(rule, body).err()).is_some_and(|error| !error.of_own_body())
        });
        Ok(bodies)
    }

    /// The bodies of `rule` alone, as [`held_facts`](Self::held_facts) reads
    /// them.
    async fn held_bodies(&self, rule: &Entity) -> Result<Vec<Fact>, EvaluationError> {
        let bodies = self.held_facts(stored_source_selector(rule)).await?;
        Ok(sources_of(rule, bodies))
    }

    /// Every fact `selector` reads from the layers this query reads rules
    /// from, as [`rule_bodies_held`](Self::rule_bodies_held) reads bodies:
    /// each line's tree and overlay, the session layers, the staged
    /// layers and this query's overlay. Read only on the way to a person
    /// (a source map, [`said_as_written`](Self::said_as_written)), never
    /// while a rule is resolved.
    ///
    /// Recorded as demand on what decided the read: the facts read are
    /// no rows of the answer, and a change of one can change any row, so
    /// a subscription evaluates afresh when one arrives or goes. No rule
    /// set is assembled from them, so they are no rule-discovery read
    /// ([`read_rules`](Self::read_rules)).
    async fn held_facts(
        &self,
        selector: Selector<Constrained>,
    ) -> Result<Vec<Fact>, EvaluationError> {
        #[cfg(test)]
        if let Some(source) = self.sources.first() {
            let cache = source.as_view().rule_cache();
            cache.names_read.fetch_add(1, AtomicOrdering::Relaxed);
        }
        let mut facts: Vec<Fact> = Vec::new();
        let manifest = &self.format().await?.manifest;
        if let Some(demand) = &self.demand {
            demand.record_rules(&selector, manifest);
        }
        let lines = of_each(&self.sources, |_, source| {
            let selector = selector.clone();
            async move {
                select_from_source(source, self.env, selector)
                    .await?
                    .try_collect::<Vec<_>>()
                    .await
            }
        })
        .await;
        for (index, line) in lines.into_iter().enumerate() {
            self.record_line(index, manifest);
            let rows =
                line.map_err(|e| EvaluationError::Store(format!("source map scan: {e:?}")))?;
            for row in rows {
                match row.to_owned() {
                    Ok(fact) => facts.push(fact),
                    Err(DialogCorpusError::CorruptEntry(reason)) => {
                        dialog_corpus::pass_over(row.key(), reason);
                    }
                    Err(error) => {
                        return Err(EvaluationError::Store(format!(
                            "source map scan: {error:?}"
                        )));
                    }
                }
            }
            facts.extend(self.line_overlay(index).scan(&selector));
        }
        for (_, memory) in self.memories() {
            facts.extend(memory.scan(&selector));
        }
        for layer in self.rule_layers() {
            facts.extend(layer.scan(&selector));
        }
        facts.extend(self.overlay.scan(&selector));
        Ok(facts)
    }

    /// The variables of each body held under `rule` that decodes, each
    /// set once and sorted: one entity may hold two bodies (one rule
    /// beside another a peer moved there), and a map describes one of
    /// them. Empty where no body held there decodes. `None` where a map on
    /// `rule` describes another definition, whose variables are not known
    /// here: `rule` is no entity of a rule (a concept has its own), or what
    /// it holds is no rule's body (a rule about syntax is kept as a value).
    async fn body_variables_held(
        &self,
        rule: &Entity,
    ) -> Result<Option<Vec<BTreeSet<String>>>, EvaluationError> {
        let scheme = rule.as_str().split(':').next();
        if !matches!(scheme, Some("rule" | "deduce" | "induce")) {
            return Ok(None);
        }
        let mut held: Vec<BTreeSet<String>> = Vec::new();
        let bodies = self.held_bodies(rule).await?;
        for fact in bodies {
            let named = NamedDefinition::of(&fact.is);
            if named.is_ok_and(|named| named.definition().is_about_syntax()) {
                return Ok(None);
            }
            if let Some(variables) = body_variables(&fact.is)
                && !held.contains(&variables)
            {
                held.push(variables);
            }
        }
        held.sort();
        Ok(Some(held))
    }

    /// `error`, refusing the rule stored under `rule`, with the variable
    /// it names said as the rule's author wrote it ([`crate::rules::source`]):
    /// from the first map of the rule that reads against the body refused
    /// and names that variable. Maps are read as every other fact is, first
    /// from this query's overlay, where a rule the caller laid writes its
    /// map, so the caller's own spelling wins as a commit's does, then
    /// from every layer the query reads rules from. An error naming no
    /// variable, or a rule with no such map, is given back as it is.
    async fn said_as_written(
        &self,
        rule: &Entity,
        error: RuleError,
    ) -> Result<RuleError, EvaluationError> {
        let Some(name) = error.stored_variable() else {
            return Ok(error);
        };
        // An entity may hold another body beside the one refused so.
        let bodies = self.held_bodies(rule).await?;
        let mut bodies = bodies.into_iter().map(|fact| fact.is).filter(is_body);
        let refused = |body: &Value| self.judged(rule, body).err().as_ref() == Some(&error);
        let Some(variables) = bodies.find(refused).and_then(|body| body_variables(&body)) else {
            return Ok(error);
        };
        let selector = source::maps_of(rule);
        let naming = |maps: Vec<Fact>| -> Option<SourceMap> {
            source::pick(source::map_values(maps), &variables, name)
        };
        // The overlay first: the layers are read only where it holds no
        // such map.
        let map = match naming(self.overlay.scan(&selector)) {
            Some(map) => Some(map),
            None => naming(self.held_facts(selector).await?),
        };
        Ok(match map {
            Some(map) => error.written(&map),
            None => error,
        })
    }

    /// [`said_as_written`](Self::said_as_written), boxed and asked only
    /// of an error naming a variable: awaited in place its reads would
    /// size every future that resolves rules for an error nearly no rule
    /// has.
    async fn said_boxed(
        &self,
        rule: &Entity,
        error: RuleError,
    ) -> Result<RuleError, EvaluationError> {
        match error.stored_variable() {
            None => Ok(error),
            Some(_) => Box::pin(self.said_as_written(rule, error)).await,
        }
    }

    /// Each of `refused`, why a body under `rule` is no rule here, as
    /// [`said_as_written`](Self::said_as_written) says it, in their order.
    async fn said_together(
        &self,
        rule: &Entity,
        refused: Vec<RuleError>,
    ) -> Result<Vec<RuleError>, EvaluationError> {
        try_join_all(
            refused
                .into_iter()
                .map(|error| self.said_boxed(rule, error)),
        )
        .await
    }

    /// Every source map the layers hold that this release does not read,
    /// by the entity of the rule it is of and with why, sorted by entity: one whose
    /// names do not decode, that names a variable the rule it describes
    /// does not hold, or that sits on a rule's entity holding no body that
    /// reads. Such a map is passed over where a refusal
    /// is said, and the rule runs as before; this is where an application
    /// learns of it. A map of another definition is held to decode, and to
    /// nothing else: a later release may write one.
    pub(crate) async fn source_errors(
        &self,
    ) -> Result<Vec<(Entity, SourceMapError)>, EvaluationError> {
        let mut held: Vec<(Result<Entity, Entity>, Value)> = Vec::new();
        for fact in self.held_facts(source::every_map()).await? {
            // One kept where no rule's are is no rule's: it is reported under
            // the entity it stands on.
            let of = mapped(&fact.of).ok_or(fact.of);
            let fact = (of, fact.is);
            if !held.contains(&fact) {
                held.push(fact);
            }
        }
        held.sort_by(|(a, x), (b, y)| a.cmp(b).then_with(|| source::order(x, y)));
        let subjects: BTreeSet<&Entity> =
            held.iter().filter_map(|(of, _)| of.as_ref().ok()).collect();
        let bodies: HashMap<&Entity, Option<Vec<BTreeSet<String>>>> =
            try_join_all(subjects.into_iter().map(|subject| async move {
                let known = self.body_variables_held(subject).await?;
                Ok::<_, EvaluationError>((subject, known))
            }))
            .await?
            .into_iter()
            .collect();
        let mut errors: Vec<(Entity, SourceMapError)> = Vec::new();
        for (of, value) in &held {
            let (subject, known) = match of {
                Ok(rule) => (rule, bodies.get(rule).and_then(Option::as_deref)),
                Err(stray) => (stray, Some(&[][..])),
            };
            if let Err(error) = source::read_against(value, known) {
                errors.push((subject.clone(), error));
            }
        }
        errors.sort_by(|(one, _), (other, _)| one.cmp(other));
        Ok(errors)
    }

    /// `dialog.fact/held-nowhere` rows: one per value or blob that the head
    /// of the branch read names and no remote of it holds, of the entity
    /// of the fact that names it (of the blob where none does) and valued
    /// with what is missing, narrowed by the selector's entity and value.
    async fn select_held_nowhere(
        &self,
        input: Selector<Constrained>,
    ) -> Result<FactStream<'a>, DialogCorpusError> {
        let mut rows: Vec<Fact> = Vec::new();
        for source in &self.sources {
            let view = source.as_view();
            let Some(branch) = view.named() else {
                continue;
            };
            let listed = listed(branch, view.revision(), self.env)
                .await
                .map_err(|error| DialogCorpusError::Storage(format!("held nowhere: {error}")))?;
            for entry in listed {
                rows.push(Fact {
                    the: HELD_NOWHERE.clone(),
                    of: entry.of()?,
                    is: Value::String(entry.to_string()),
                });
            }
        }
        rows.retain(|row| {
            input.entity().is_none_or(|of| *of == row.of)
                && input.value().is_none_or(|is| *is == row.is)
        });
        rows.dedup();
        Ok(Box::pin(stream::iter(
            rows.into_iter().map(|row| Ok(row.into())),
        )))
    }

    /// `dialog.source/invalid` rows: one per source map the layers hold
    /// and this release does not read ([`source_errors`](Self::source_errors)),
    /// of the entity holding the map and valued with why, narrowed by the
    /// selector's entity and value. Nothing stored under the attribute is
    /// read.
    async fn select_source_invalid(
        &self,
        input: Selector<Constrained>,
    ) -> Result<FactStream<'a>, DialogCorpusError> {
        let errors = self
            .source_errors()
            .await
            .map_err(|error| DialogCorpusError::Storage(format!("source maps: {error}")))?;
        let mut rows: Vec<Fact> = errors
            .into_iter()
            .map(|(subject, error)| Fact {
                the: SOURCE_INVALID.clone(),
                of: subject,
                is: Value::String(error.to_string()),
            })
            .filter(|row| {
                input.entity().is_none_or(|of| *of == row.of)
                    && input.value().is_none_or(|is| *is == row.is)
            })
            .collect();
        rows.dedup();
        Ok(Box::pin(stream::iter(
            rows.into_iter().map(|row| Ok(row.into())),
        )))
    }
}

impl LeavesOut for QueryEnv<'_> {
    fn leave_out(&self, row: unmade::LeftOut) {
        self.shared.leave_out(row);
    }
}

impl BodyMemo for QueryEnv<'_> {
    fn memo(&self) -> Option<&Memo> {
        Some(&self.memo)
    }
}

impl QueryEnv<'_> {
    /// `bundle` carrying this query's retained fixpoint, when a polling
    /// subscription is evaluating `concept` recursively. Attached per
    /// query, never cached: it belongs to the subscription.
    fn continuing(&self, concept: &Entity, bundle: ConceptRules) -> ConceptRules {
        match &self.fixpoint {
            Some((entity, continuation)) if entity == concept && bundle.recursion().is_some() => {
                bundle.with_continuation(continuation.clone())
            }
            _ => bundle,
        }
    }
}

impl<'a> QueryEnv<'a> {
    /// Every rule under `index` at `key`, unioned across layers: each
    /// line's durable layer (committed, head-cached) and session
    /// overlay, the per-query overlay, and the staged layers, the last
    /// three read fresh. Each rule comes with when it was installed: a
    /// committed rule at the standing of the commit it is indexed since,
    /// any other as pending, newer than every commit. One held already and
    /// written again is no newer for it.
    ///
    /// A rule that is [out of force](Self::out_of_force) for what it needs
    /// derived is set aside, as a rule that does not compile is: reported
    /// in `skipped`, and not evaluated. A verdict on a commit takes the
    /// same rules, so it judges the program reads evaluate.
    #[tracing::instrument(skip_all, name = "resolve_rules")]
    async fn resolve_rules(
        &self,
        index: Index,
        key: &Entity,
        skipped: &mut Vec<Entry>,
    ) -> Result<Vec<(DeductiveRule, Installed)>, EvaluationError> {
        let gathered = self.gather_rules(index, key, skipped).await?;
        // Nearly every rule needs nothing derived: those are taken as
        // gathered, with nothing asked and nothing copied.
        if gathered.iter().all(|(rule, _)| rule.needs().is_empty()) {
            return Ok(gathered);
        }
        let mut resolved = Vec::with_capacity(gathered.len());
        for (rule, installed) in gathered {
            match self.out_of_force(&rule).await? {
                None => resolved.push((rule, installed)),
                Some(reason) => skipped.push(Entry::RuleSkipped {
                    rule: rule.this(),
                    concludes: key.clone(),
                    reason,
                }),
            }
        }
        Ok(resolved)
    }

    /// Why `rule` is not in force for what it needs derived, if it is not:
    /// it does not read a relation it needs, the `reads` index does not
    /// list it as reading one, or no rule here derives one.
    ///
    /// The first two are of a rule a peer wrote. What derives a relation
    /// brings into force the rules listed as reading it, and finds them
    /// there: one that is not would be met where some other read led to it
    /// and not where none did, so whether it were in force would go by what
    /// was committed before.
    ///
    /// Asked of a rule needing nothing, as nearly every rule is, it answers
    /// at once. The index is read beside the lookup of what derives the
    /// need, so it adds no round trip.
    async fn out_of_force(
        &self,
        rule: &DeductiveRule,
    ) -> Result<Option<RuleError>, EvaluationError> {
        if rule.needs().is_empty() {
            return Ok(None);
        }
        if let Some(relation) = need_unread(rule) {
            return Ok(Some(RuleError::NeedsUnread { relation }));
        }
        let listed = Box::pin(self.need_unlisted(rule));
        let (unlisted, unmet) = try_join(listed, self.unmet_boxed(rule.needs())).await?;
        Ok(unlisted
            .map(|relation| RuleError::NeedsUnlisted { relation })
            .or(unmet.map(|relation| RuleError::Needs { relation })))
    }

    /// The first relation `rule` needs derived that no layer's `reads`
    /// index lists it under.
    async fn need_unlisted(&self, rule: &DeductiveRule) -> Result<Option<String>, EvaluationError> {
        let this = rule.this();
        let manifest = &self.format().await?.manifest;
        for need in rule.needs() {
            let on = need.parse::<CorpusRelation>().ok();
            let Some(on) = on.and_then(|the| on_entity(&the)) else {
                return Ok(Some(need.clone()));
            };
            let selector = Selector::new()
                .the(reads_attr())
                .of(this.clone())
                .is(Value::Entity(on));
            self.read_rules(&selector, manifest);
            let mut listed = self
                .overlays()
                .any(|overlay| !overlay.scan(&selector).is_empty())
                || self
                    .rule_layers()
                    .any(|staged| !staged.scan(&selector).is_empty());
            let read = |facts: Result<Vec<Fact>, DialogCorpusError>| match facts {
                Ok(facts) => Ok(!facts.is_empty()),
                Err(e) => Err(EvaluationError::Store(format!("rule index lookup: {e:?}"))),
            };
            if self.ahead.rules.initialized() {
                // A read of every rule asks the lines together; any other
                // stops at the first line that lists it.
                let lines = of_each(&self.sources, |_, source| {
                    self.select_tree(source, selector.clone())
                })
                .await;
                for line in lines {
                    listed |= read(line)?;
                }
            } else {
                for source in &self.sources {
                    if listed {
                        break;
                    }
                    listed = read(self.select_tree(source, selector.clone()).await)?;
                }
            }
            if !listed {
                return Ok(Some(need.clone()));
            }
        }
        Ok(None)
    }

    /// Whether `rule` is one that deriving what it needs brings into force:
    /// it [reads](need_unread) each relation it needs and is
    /// [listed](Self::need_unlisted) as reading it.
    async fn counts(&self, rule: &DeductiveRule) -> Result<bool, EvaluationError> {
        Ok(need_unread(rule).is_none() && self.need_unlisted(rule).await?.is_none())
    }

    /// [`unmet`](Self::unmet), asked only of a rule needing something,
    /// and boxed: the walk holds a whole rule gathering of its own, and
    /// awaited in place it would size every future that resolves rules
    /// (a query's, a commit's derivation) for it, though nearly no rule
    /// needs a relation derived.
    pub(crate) async fn unmet_boxed(
        &self,
        needs: &[String],
    ) -> Result<Option<String>, EvaluationError> {
        match needs.is_empty() {
            true => Ok(None),
            false => Box::pin(self.unmet(needs)).await,
        }
    }

    /// The first relation of `needs`, what a rule needs derived, that no
    /// rule here derives: none of a built-in, and no rule the layers hold
    /// under the relation's `derives` key that this release reads. A rule
    /// deriving it is counted whatever it needs itself, so what rules need
    /// is read one step deep and a peer's rules needing each other in a
    /// ring cannot make this walk without end. A deductive rule's needs
    /// and an inductive rule's are asked alike.
    pub(crate) async fn unmet(&self, needs: &[String]) -> Result<Option<String>, EvaluationError> {
        for need in needs {
            let Some(on) = need
                .parse::<CorpusRelation>()
                .ok()
                .and_then(|the| on_entity(&the))
            else {
                return Ok(Some(need.clone()));
            };
            if derived_relation(&on).is_some_and(|name| builtin_derived().contains(name)) {
                continue;
            }
            if self
                .gather_rules(Index::Deriving, &on, &mut Vec::new())
                .await?
                .is_empty()
            {
                return Ok(Some(need.clone()));
            }
        }
        Ok(None)
    }

    /// Every rule under `index` at `key` this release reads, as
    /// [`resolve_rules`](Self::resolve_rules) finds them, before what
    /// each needs derived is asked.
    async fn gather_rules(
        &self,
        index: Index,
        key: &Entity,
        skipped: &mut Vec<Entry>,
    ) -> Result<Vec<(DeductiveRule, Installed)>, EvaluationError> {
        // A step is found where the rule it is of was: nothing stores it.
        if let Some(relation) = derived_relation(key)
            && is_gathered(relation)
        {
            let step = self.kept_rules().and_then(|cache| cache.step(relation));
            return Ok(step
                .into_iter()
                .map(|step| (step, Installed::Builtin))
                .collect());
        }
        let mut rules: Vec<Resolved> = Vec::new();
        let manifest = &self.format().await?.manifest;
        // The lines are read together, so a stack of cold layers waits for
        // the slowest of them and not for each in turn. What is gathered,
        // and which line's error is the answer, follow the lines' order,
        // whichever answers first.
        let durables = of_each(&self.sources, |line, source| {
            self.durable_rules(line, source, index, key)
        })
        .await;
        for (line, durable) in durables.into_iter().enumerate() {
            let mut durable = durable?;
            let mut overlaid = self.overlay_rules(self.line_overlay(line), index, key, manifest)?;
            if self.verdict_on().is_some() {
                durable.retain(|rule| !self.withdraws(rule, &|layer| self.binds_line(layer, line)));
                let overlay = self.overlay_layer(line);
                overlaid
                    .retain(|rule| !self.withdraws(rule, &|layer| layer.layer() == Some(&overlay)));
            }
            rules.extend(durable);
            rules.extend(overlaid);
        }
        for (name, memory) in self.memories() {
            let mut held = self.overlay_rules(memory, index, key, manifest)?;
            held.retain(|rule| !self.withdraws(rule, &|layer| layer.layer() == Some(name)));
            rules.extend(held);
        }
        // The rules the caller laid over this query. One the store would
        // refuse for what it concludes never comes here: the query was
        // refused before it read ([`refused_laid`]). One refused for the
        // program it is in, or for what it needs, is left out and
        // reported, and the rest answers: a peer's rule can bring that
        // about.
        rules.extend(self.overlay_rules(&self.overlay, index, key, manifest)?);
        for layer in self.rule_layers() {
            let mut staged = self.staged_rules(layer, index, key, manifest);
            staged.retain(|rule| self.admits(rule));
            rules.extend(staged);
        }
        let only = match (index, self.only.as_deref()) {
            (Index::Deriving, Some((on, rules))) if on == key => Some(rules),
            _ => None,
        };
        let kept = self.kept_rules();
        let mut resolved = Vec::with_capacity(rules.len());
        for rule in rules {
            if let (Ok((rule, _)), Some(kept)) = (&rule, &kept) {
                kept.keep_steps(rule.steps());
            }
            match rule {
                Ok((rule, _)) if only.is_some_and(|only| !only.contains(&rule.this())) => {}
                Ok(rule) => resolved.push(rule),
                Err((rule, reason)) => skipped.push(Entry::RuleSkipped {
                    rule,
                    concludes: key.clone(),
                    reason,
                }),
            }
        }
        Ok(resolved)
    }

    /// The heads of `rule` re-spelled onto the attribute concept
    /// `attribute`, cached on the first line by content address: one per
    /// write of the relation, which a rule writing it about two entities
    /// makes twice. `None` for a rule whose heads cannot be made, which
    /// joins `skipped`: it is left out, and fails no read of what the other
    /// rules and the facts say.
    fn head_for(
        &self,
        rule: &DeductiveRule,
        on: &Entity,
        skipped: &mut Vec<Entry>,
    ) -> Option<Arc<[DeductiveRule]>> {
        let cache = self
            .sources
            .first()
            .map(|source| source.as_view().rule_cache());
        let mut leave_out = |reason: RuleError| {
            skipped.push(Entry::RuleSkipped {
                rule: rule.this(),
                concludes: on.clone(),
                reason,
            });
            None
        };
        #[cfg(test)]
        if cache
            .as_ref()
            .is_some_and(|cache| cache.headless.lock().contains(&rule.this()))
        {
            return leave_out(RuleError::IllTyped {
                reason: "rule head: refused by a test".into(),
            });
        }
        let identity = rule.compiled_identity();
        if let (Some(cache), Some(identity)) = (&cache, &identity)
            && let Some(heads) = cache.head(identity, on)
        {
            return Some(heads);
        }
        let heads: Arc<[DeductiveRule]> = match head_onto(rule, on) {
            Ok(heads) => heads.into(),
            Err(reason) => return leave_out(reason),
        };
        if let (Some(cache), Some(identity)) = (cache, identity) {
            cache.record_head(identity, on.clone(), heads.clone());
        }
        Some(heads)
    }

    /// The rules filed under the `derives` key `on`, by the entities they
    /// are stored under. The rules a bundle holds do not say: one that reads
    /// a keyed collection is held as it is evaluated, which is another rule
    /// than the one stored.
    pub(crate) async fn rules_deriving(&self, on: &Entity) -> Result<Vec<Entity>, EvaluationError> {
        let rules = self
            .resolve_rules(Index::Deriving, on, &mut Vec::new())
            .await?;
        Ok(rules.into_iter().map(|(rule, _)| rule.this()).collect())
    }

    /// The rule bundle for `descriptor`, resolved from every layer.
    ///
    /// A built-in concept is exact: nothing stores or derives its
    /// attributes besides the engine, so its rules install as written.
    /// An attribute concept is the relation of its attribute: the
    /// implicit scan plus the head of every rule deriving the
    /// attribute, found by the `derives` index and by the built-ins.
    /// Any other concept selects: its rule reads each derived attribute
    /// through the attribute concept and the rest from stored facts, so
    /// a rule written against a wider or narrower concept still answers
    /// the attributes it derives. Neither path reads a rule's
    /// `conclusion` (see [`Index`]).
    ///
    /// Beside it, for an attribute concept read under a type that some
    /// rule deriving the relation concludes it under another, the bundle
    /// under every type:
    /// the rules a read under no type takes, which the program analysis
    /// draws its graph over and a read of a relation on a cycle
    /// evaluates (see
    /// [`QuarantineReason::TypedRecursion`]). `None` where
    /// the two are one: the read declares no type, or every rule it
    /// finds concludes the type it reads.
    ///
    /// [`QuarantineReason::TypedRecursion`]: dialog_query::session::QuarantineReason::TypedRecursion
    #[tracing::instrument(skip_all, name = "resolve_bundle")]
    async fn resolve_bundles(
        &self,
        descriptor: &ConceptDescriptor,
        plan_cache: PlanCache,
        skipped: &mut Vec<Entry>,
    ) -> Result<(ConceptRules, Option<Box<ConceptRules>>), EvaluationError> {
        let concept = descriptor.this();

        if let Some((_, field)) = descriptor.attribute_field() {
            let canonical = ConceptDescriptor::of_attribute(field);
            let mut every: Option<Box<ConceptRules>> = None;
            let mut bundle = ConceptRules::with_plan_cache(&canonical, plan_cache.clone());
            // The one source rule every head comes from, if it is one
            // and none of them folds: while nothing is stored under the
            // attribute, that rule re-headed onto the concept is its
            // whole answer and needs no election.
            let mut sole: Option<Option<DeductiveRule>> = None;
            let mut note = |head: &DeductiveRule| {
                sole = Some(match (sole.take(), head.origin()) {
                    // Ruled out once, ruled out for good: a later head
                    // split from a source never reinstates it.
                    (Some(None), _) | (_, None) => None,
                    (None, Some(origin)) => Some(origin.rule.clone()),
                    (Some(Some(known)), Some(origin)) if known.same(&origin.rule) => Some(known),
                    (Some(Some(_)), Some(_)) => None,
                });
            };
            // The rules deriving the relation the field reads, found by
            // the `derives` index, whatever cardinality this read
            // declares over the relation: the key is the relation's
            // `on:` entity. Of their heads, those the read's type reads
            // are installed ([`DeductiveRule::concludes_for`]): two rules
            // concluding the relation under two types answer two
            // attributes, and a read declaring no type reads both.
            let single = ConceptDescriptor::of_attribute(&ConceptFieldDescriptor::required(
                field.descriptor().clone().plain(),
            ));
            let on = derives_keys(&single).into_iter().next();
            let builtins = on.as_ref().map(builtin_deriving).unwrap_or_default();
            // A built-in head is found and narrowed by its type as any
            // other is.
            let kind = field.content_type();
            if builtins.iter().any(|head| !head.concludes_for(kind)) {
                let mut all = ConceptRules::with_plan_cache(&canonical, plan_cache.clone());
                for head in builtins {
                    all.install(head.clone());
                }
                every = Some(Box::new(all));
            }
            for head in builtins {
                if head.concludes_for(kind) {
                    bundle.install(head.clone());
                }
            }
            if let Some(on) = on {
                // A rule reading a keyed collection some rule concludes
                // entries of reads it through the collection's attribute
                // concept, so a recursion through the collection is one
                // the analysis sees and a subscription follows.
                // Only the keys the body's own reads name are asked.
                let (rules, collection) = try_join(
                    self.resolve_rules(Index::Deriving, &on, skipped),
                    self.collection_of(field),
                )
                .await?;
                // An entry of a keyed collection that no rule in force
                // concludes by its own name is read through the collection.
                if rules.is_empty()
                    && builtins.is_empty()
                    && let Some(collection) = collection
                {
                    let entry = field
                        .descriptor()
                        .clone()
                        .plain()
                        .from_entries_of(collection);
                    let derived =
                        HashSet::from([relation_concept(&ConceptFieldDescriptor::required(entry))]);
                    let bundle = match self.selecting(&canonical, &derived, None)? {
                        Some(selecting) => {
                            ConceptRules::with_implicit(selecting.rule, true, plan_cache)
                        }
                        None => bundle,
                    };
                    return Ok((bundle, None));
                }
                // Nothing reads what a query concludes, so no recursion goes
                // through it, and its reads find their collections as they
                // are evaluated: what they name is not asked ahead of them.
                let queried = concludes_a_query(descriptor);
                for (rule, installed) in rules {
                    let reads = !queried && ProgramAnalysis::reads_relations(&rule);
                    let Some(heads) = self.head_for(&rule, &on, skipped) else {
                        continue;
                    };
                    for head in heads.iter() {
                        let admitted = head.concludes_for(kind);
                        #[cfg(test)]
                        let admitted = admitted || self.untyped();
                        if !admitted && every.is_none() {
                            // The first head of another type: the bundle
                            // under every type starts as this one stands.
                            let mut all =
                                ConceptRules::with_plan_cache(&canonical, plan_cache.clone());
                            all.extend(&bundle);
                            every = Some(Box::new(all));
                        }
                        // The entries read through their collection, which
                        // they are only while no rule derives them themselves.
                        let (read, entries) = match reads {
                            true => {
                                self.asking_derives(|derives| {
                                    let entries = RefCell::new(BTreeSet::new());
                                    let read = head.reading_collections(&|the: &The| {
                                        let derived =
                                            derives_name(the).is_some_and(|name| derives(&name));
                                        let reach = Reach::of(the);
                                        if !derived
                                            && matches!(the, The::Relation(_))
                                            && collection_name(&reach)
                                                .is_some_and(|name| derives(&name))
                                        {
                                            entries.borrow_mut().extend(reach.on_entity());
                                        }
                                        derived
                                    });
                                    (read, entries.into_inner())
                                })
                                .await?
                            }
                            false => (Ok(None), BTreeSet::new()),
                        };
                        // The first rule that derives such an entry changes
                        // how it is read, so its key is rule demand.
                        if !entries.is_empty() {
                            let manifest = &self.format().await?.manifest;
                            for on in &entries {
                                self.read_rules(&Index::Deriving.selector(on), manifest);
                            }
                        }
                        let read = match read {
                            Ok(read) => read,
                            Err(_) if self.verdict_on().is_some() => continue,
                            // It costs the rule and not whoever reads the
                            // relation: a peer's rule can bring it about.
                            Err(error) => {
                                skipped.push(Entry::RuleSkipped {
                                    rule: rule.this(),
                                    concludes: on.clone(),
                                    reason: RuleError::IllTyped {
                                        reason: error.to_string(),
                                    },
                                });
                                continue;
                            }
                        };
                        let head = read.unwrap_or_else(|| head.clone());
                        if let Some(every) = every.as_mut() {
                            every.install_head(head.clone(), installed.clone(), &rule);
                        }
                        if admitted {
                            note(&head);
                            bundle.install_head(head, installed.clone(), &rule);
                        }
                    }
                }
            }
            // A verdict evaluates nothing, so it asks for no covering rule.
            if self.verdict_on().is_none()
                && builtins.is_empty()
                && let Some(Some(source)) = sole
                && let Some(attribute) = field.the().attribute()
                && let Some(covering) = source.covering(&canonical)
            {
                return Ok((
                    bundle.with_exact(Exact {
                        rule: covering,
                        attributes: vec![attribute],
                        source: source.compiled_identity().into_iter().collect(),
                    }),
                    every,
                ));
            }
            return Ok((bundle, every));
        }

        // A built-in concept is a closed view: its rows are tuples over
        // other entities (an upstream's name, subject and peer flattened
        // onto the branch tracking it), which per-attribute selection
        // would pair across upstreams. Nothing stores or derives its
        // attributes besides the engine, so it evaluates as written.
        let builtins = builtin(&concept);
        if !builtins.is_empty() {
            return Ok((assemble(descriptor, builtins, plan_cache), None));
        }

        let mut derived: HashSet<Entity> = HashSet::new();
        let mut deriving: HashSet<Entity> = HashSet::new();
        // The one source rule deriving every derived attribute, if it is
        // one: the concept's exact evaluation while nothing is stored
        // under them. A built-in head, a reducing rule, a second source
        // or a keyed collection rules it out.
        let mut sole: Option<Option<(DeductiveRule, Vec<dialog_corpus::Relation>)>> = None;
        for (_, field) in descriptor.with().iter() {
            let attribute = ConceptDescriptor::of_attribute(field);
            // Keyed by the relation's own attribute concept, read
            // plainly, which is what a legacy rule concluded.
            let entity = relation_concept(field);
            let keys = derives_keys(&attribute);
            let kind = field.content_type();
            let mut rules: Vec<DeductiveRule> = keys
                .iter()
                .flat_map(builtin_deriving)
                .filter(|head| head.concludes_for(kind))
                .cloned()
                .collect();
            let from_builtin = !rules.is_empty();
            // Only the rules with a head the field's type reads derive
            // it: a rule concluding the relation under another type
            // concludes another attribute.
            for on in keys {
                let (resolved, collection) = try_join(
                    self.resolve_rules(Index::Deriving, &on, skipped),
                    self.collection_of(field),
                )
                .await?;
                // An entry of a keyed collection that no rule in force
                // concludes by its own name is read through the collection.
                if resolved.is_empty()
                    && !from_builtin
                    && let Some(collection) = collection
                {
                    let entry = field.descriptor().clone().from_entries_of(collection);
                    derived.insert(relation_concept(&ConceptFieldDescriptor::required(entry)));
                    sole = Some(None);
                }
                rules.reserve(resolved.len());
                for (rule, _) in resolved {
                    // The rule's own conclusion answers first, which
                    // re-heads nothing; its heads, where it writes the
                    // relation otherwise than it concludes it.
                    let concludes = || {
                        rule.conclusion().with().iter().any(|(_, head)| {
                            head.the() == field.the() && reads_concluded(kind, head.content_type())
                        })
                    };
                    let read = kind.is_none()
                        || concludes()
                        || self
                            .head_for(&rule, &on, skipped)
                            .is_some_and(|heads| heads.iter().any(|head| head.concludes_for(kind)));
                    #[cfg(test)]
                    let read = read || self.untyped();
                    if read {
                        rules.push(rule);
                    }
                }
            }
            if !rules.is_empty() {
                derived.insert(entity.clone());
            }
            if !rules.is_empty() {
                let candidate = match (&sole, field.the().attribute()) {
                    (Some(None), _) | (_, None) => None,
                    _ if from_builtin => None,
                    (current, Some(attribute)) => {
                        let mut found: Option<(DeductiveRule, Vec<dialog_corpus::Relation>)> =
                            current.clone().flatten();
                        let mut ok = true;
                        for rule in &rules {
                            if !rule.reduce().is_empty() {
                                ok = false;
                                break;
                            }
                            match &mut found {
                                None => found = Some((rule.clone(), Vec::new())),
                                Some((known, _)) if known.same(rule) => {}
                                Some(_) => {
                                    ok = false;
                                    break;
                                }
                            }
                        }
                        if ok {
                            if let Some((_, attributes)) = &mut found {
                                attributes.push(attribute);
                            }
                            found
                        } else {
                            None
                        }
                    }
                };
                sole = Some(candidate);
            }
            deriving.extend(rules.iter().filter_map(DeductiveRule::compiled_identity));
        }
        // Nothing derived: the descriptor's own implicit rule, whose
        // plans it memoizes, is the selecting rule.
        let bundle = if derived.is_empty() {
            ConceptRules::with_plan_cache(descriptor, plan_cache)
        } else {
            // A verdict evaluates nothing, so it asks for no covering rule.
            let sole = sole.flatten().filter(|_| self.verdict_on().is_none());
            let Some(selecting) = self.selecting(descriptor, &derived, sole)? else {
                return Ok((ConceptRules::with_plan_cache(descriptor, plan_cache), None));
            };
            let bundle = ConceptRules::with_implicit(selecting.rule, true, plan_cache);
            match selecting.exact {
                Some(exact) => bundle.with_exact(exact),
                None => bundle,
            }
        };
        Ok((bundle, None))
    }

    /// Queue the keyed collection that the relation `descriptor` reads is an
    /// entry of, where rules conclude the relation by its own name, which
    /// `bundle` holds, and others entries of the collection. A read runs the
    /// first alone, and the analysis draws it to both, so that a cycle is
    /// judged alike whether the relation has a rule in force or not.
    async fn beside(
        &self,
        descriptor: &ConceptDescriptor,
        bundle: &ConceptRules,
        queue: &mut Vec<ConceptDescriptor>,
    ) -> Result<(), EvaluationError> {
        let Some((_, field)) = descriptor.attribute_field() else {
            return Ok(());
        };
        if bundle.installed().is_empty() {
            return Ok(());
        }
        if let Some(collection) = self.collection_of(field).await? {
            let entry = field.descriptor().clone().from_entries_of(collection);
            queue.push(ConceptDescriptor::of_attribute(
                &ConceptFieldDescriptor::required(entry),
            ));
        }
        Ok(())
    }

    /// The keyed collection `field`'s relation is an entry of, where a rule
    /// in force concludes entries of it. The first such rule changes what a
    /// read of the field answers, so the collection's key is rule demand
    /// either way. A rule of it that is left out is reported by the read of
    /// the collection.
    async fn collection_of(
        &self,
        field: &ConceptFieldDescriptor,
    ) -> Result<Option<The>, EvaluationError> {
        let held = field.the().attribute().as_ref().and_then(The::holding);
        let Some((collection, _)) = held else {
            return Ok(None);
        };
        let Some(on) = Reach::of(&collection).on_entity() else {
            return Ok(None);
        };
        let rules = self
            .resolve_rules(Index::Deriving, &on, &mut Vec::new())
            .await?;
        Ok((!rules.is_empty()).then_some(collection))
    }

    /// The rule `descriptor` selects its rows by, each field read through
    /// what `derived` holds of it: the concept of its relation, or that of
    /// the keyed collection the relation is an entry of. The covering rule is
    /// beside it where `sole` is the one source of all that is derived.
    ///
    /// Both are functions of these three: built once per branch and kept.
    /// `None` for a verdict on a concept that no read answers.
    fn selecting(
        &self,
        descriptor: &ConceptDescriptor,
        derived: &HashSet<Entity>,
        sole: Option<(DeductiveRule, Vec<dialog_corpus::Relation>)>,
    ) -> Result<Option<Selecting>, EvaluationError> {
        let cache = self
            .sources
            .first()
            .map(|source| source.as_view().rule_cache());
        let mut derived_key: Vec<Entity> = derived.iter().cloned().collect();
        derived_key.sort();
        let sole_key = sole.as_ref().and_then(|(rule, _)| rule.compiled_identity());
        if let Some(selecting) = cache
            .as_ref()
            .and_then(|cache| cache.selecting(descriptor, &derived_key, &sole_key))
        {
            return Ok(Some(selecting));
        }
        let through = |field: &ConceptFieldDescriptor| {
            if derived.contains(&relation_concept(field)) {
                return Some(field.the().clone());
            }
            let (collection, _) = The::holding(&field.the().attribute()?)?;
            let entry = field
                .descriptor()
                .clone()
                .from_entries_of(collection.clone());
            derived
                .contains(&relation_concept(&ConceptFieldDescriptor::required(entry)))
                .then_some(collection)
        };
        let rule = match DeductiveRule::selecting(descriptor, &through) {
            Ok(rule) => rule,
            // A concept no read answers reads nothing.
            Err(_) if self.verdict_on().is_some() => return Ok(None),
            Err(error) => {
                return Err(EvaluationError::Store(format!("selecting rule: {error}")));
            }
        };
        let exact = sole.and_then(|(source, attributes)| {
            source.covering(descriptor).map(|rule| Exact {
                rule,
                attributes,
                source: source.compiled_identity().into_iter().collect(),
            })
        });
        let selecting = Selecting {
            descriptor: descriptor.clone(),
            rule,
            exact,
        };
        if let Some(cache) = cache {
            cache.record_selecting(derived_key, sole_key, selecting.clone());
        }
        Ok(Some(selecting))
    }

    /// The attribute concepts to analyse from to learn whether `rules`,
    /// which a commit writes over the layers of this env, put a relation
    /// on a cycle of rules that types it twice
    /// ([`typed_cycles`](Self::typed_cycles)): the attribute each
    /// rule concludes, of each rule whose body reads a relation some rule
    /// derives, here or among `rules`, and of each rule concluding a
    /// relation some rule here derives already. A relation `domain/key` counts as derived where
    /// some rule concludes entries of a keyed collection over the domain.
    /// A rule reading only what no rule derives is on no
    /// cycle, but it may conclude into a relation one is on, and every
    /// rule concluding into a cycle's relation counts toward its types
    /// (the fixpoint's join binds a member table's rows without checking
    /// their type; issue #1200 lifts that). A commit writing only rules
    /// that read nothing derived, into relations no rule here derives,
    /// asks for no analysis. Of the rules here only the keys the rules' own
    /// reads and conclusions name are [asked](Self::asking_derives).
    async fn recursion_roots(
        &self,
        rules: &[DeductiveRule],
        waiting: &[DeductiveRule],
    ) -> Result<Vec<ConceptDescriptor>, EvaluationError> {
        // What the commit's own rules derive.
        let mut written: HashSet<&str> = HashSet::with_capacity(rules.len());
        // The domains they conclude entries of a keyed collection in.
        let mut domains: HashSet<&str> = HashSet::new();
        for rule in rules {
            for (_, field) in rule.conclusion().with().iter() {
                match field.the() {
                    The::Relation(relation) => {
                        written.insert(relation.as_str());
                    }
                    The::Collection { domain, .. } => {
                        domains.insert(domain.as_str());
                    }
                }
            }
        }
        let collects = !domains.is_empty();
        // The relations the rules read that they do not derive, and
        // whether some rule reads a keyed collection.
        let (asked, reads_written, reads_collection) = asked_relations(rules, &written);
        // Only the keys the rules' own reads and conclusions name are asked,
        // each once however many rules name it.
        self.asking_derives(|derives| {
            let derived_here: HashSet<&str> = asked
                .iter()
                .map(String::as_str)
                .filter(|name| {
                    // A relation `domain/key` is the entry under `key` of a
                    // keyed collection some rule concludes entries of, too.
                    let own = derives(name);
                    own || name
                        .split_once('/')
                        .is_some_and(|(domain, _)| domains.contains(domain))
                        || name
                            .parse()
                            .ok()
                            .and_then(|relation| collection_name(&Reach::Relation(relation)))
                            .is_some_and(|cover| derives(&cover))
                })
                .collect();
            // The relations the rules conclude that rules beneath derive
            // already: a cycle of those may run through them.
            let concluded_here: HashSet<&str> = written
                .iter()
                .copied()
                .filter(|name| derives(name))
                .collect();
            let derives_collection = |the: &The| {
                matches!(the, The::Collection { .. })
                    && derives_name(the).is_some_and(|name| derives(&name))
            };
            // What a rule waiting for a relation one of these derives
            // concludes: it may be in force once they are written.
            let mut seen: HashSet<Entity> = HashSet::new();
            let mut roots = Vec::new();
            let mut root = |rule: &DeductiveRule| {
                for (_, field) in rule.conclusion().with().iter() {
                    let root = ConceptDescriptor::of_attribute(field);
                    if seen.insert(ProgramAnalysis::node(&root)) {
                        roots.push(root);
                    }
                }
            };
            if !waiting.is_empty() {
                let concluded: HashSet<Entity> = rules.iter().flat_map(derives_entities).collect();
                let met = |need: &String| {
                    need.parse::<CorpusRelation>()
                        .ok()
                        .and_then(|the| on_entity(&the))
                        .is_some_and(|on| concluded.contains(&on))
                };
                waiting
                    .iter()
                    .filter(|rule| rule.needs().iter().any(met))
                    .for_each(&mut root);
            }
            // No rule reads what a rule derives, nor concludes into it: none
            // is on a cycle, nor on a cycle's relation.
            if derived_here.is_empty()
                && concluded_here.is_empty()
                && !reads_written
                && !reads_collection
                && !(collects
                    && rules.iter().any(|rule| {
                        rule.conclusion()
                            .with()
                            .iter()
                            .any(|(_, field)| derives_collection(field.the()))
                    }))
            {
                return roots;
            }
            let relation = |name: &str| written.contains(name) || derived_here.contains(name);
            let derived = |the: &The| match the {
                The::Relation(named) => relation(named.as_str()),
                The::Collection { .. } => collects || derives_collection(the),
            };
            let concluded = |the: &The| match the {
                The::Relation(named) => concluded_here.contains(named.as_str()),
                The::Collection { .. } => derives_collection(the),
            };
            for rule in rules {
                if !ProgramAnalysis::reads_derived(rule, &relation, &derived)
                    && !rule
                        .conclusion()
                        .with()
                        .iter()
                        .any(|(_, field)| concluded(field.the()))
                {
                    continue;
                }
                root(rule);
            }
            roots
        })
        .await
    }

    /// What the rules held here lead from and to, as far as the rules `own`
    /// can reach: one graph a line and one a layer holding rules, over
    /// exactly the layers [`rule_key`](Self::rule_key) names, for
    /// [`may_be_refused`] to be asked about `own` by.
    ///
    /// A layer is in memory, and its graph is of every rule it holds. A
    /// line's is asked about the names `own` leads from and to, each a
    /// lookup of one key of the `derives` index, about those the rules
    /// found lead to, and so on: the bodies read are of rules `own` can
    /// reach, and no other rule is read or fetched. A rule here that waits
    /// for what `own` concludes, and that nothing here concludes but rules
    /// `leaving` with the commit, is in force once `own` is; it is found by
    /// the `reads` index, and followed too. A line whose indexes list few
    /// rules is asked once which names they list, and then about those alone
    /// ([`lists`](Self::lists)).
    ///
    /// Each graph is kept by what names its rule facts, a line's in the
    /// rule cache of the line and a layer's in the first line's, so what
    /// one commit asked about the next does not ask again. The names a
    /// line's graph was asked about lead on to no name it was not, among
    /// the rules of the line: over one line and no other rules a name it
    /// knows is not followed again.
    pub(crate) async fn rules_around(
        &self,
        own: &RuleGraph,
        leaving: impl Fn(&Entity) -> bool,
    ) -> Result<Vec<Arc<RuleGraph>>, EvaluationError> {
        let mut layers = self.layer_graphs();
        let mut lines = Vec::with_capacity(self.sources.len());
        for source in &self.sources {
            let view = source.as_view();
            let cache = view.rule_cache();
            let at = RulesAt::Line(cache.rules_root(view.root()));
            let kept = cache.graph(&at);
            lines.push(LineGraph {
                at,
                kept: kept.is_some(),
                graph: kept.unwrap_or_default(),
                cache,
            });
        }
        let alone = lines.len() == 1 && layers.is_empty();

        // Most rules lead from one name and to one or two.
        let mut queue: Vec<Arc<str>> = Vec::with_capacity(3 * own.size());
        queue.extend(own.every().cloned());
        let mut seen: hashbrown::HashSet<Arc<str>> =
            hashbrown::HashSet::with_capacity(3 * own.size());
        let mut waited = false;
        let mut first_asked = true;
        loop {
            while !queue.is_empty() {
                queue.retain(|name| seen.insert(name.clone()));
                let frontier = take(&mut queue);
                let mut missing = Vec::new();
                for (at, line) in lines.iter_mut().enumerate() {
                    if !line.graph.is_listed()
                        && frontier.iter().any(|name| !line.graph.looked(name))
                    {
                        let lists = self.lists(&self.sources[at]).await;
                        line.more().list(lists);
                    }
                    let names = frontier.iter().filter(|name| !line.graph.looked(name));
                    missing.extend(names.map(|name| (at, name.clone())));
                }
                if missing.is_empty() && alone {
                    break;
                }
                let fresh: hashbrown::HashSet<Arc<str>> =
                    missing.iter().map(|(_, name)| name.clone()).collect();
                // Which rules read what `own` concludes is asked about once
                // the walk is done. The index is read there now, in the
                // round trips of the first names, where those take any.
                let first = take(&mut first_asked);
                let ahead = || async {
                    if first {
                        self.reach_reads(&lines, own).await;
                    }
                };
                let looking = self.look_up(&missing, derives_attr);
                let found = alongside(looking, ahead).await?;
                for ((line, name), found) in missing.into_iter().zip(found) {
                    lines[line].more().look(&name, found);
                }
                for name in &frontier {
                    if alone && !fresh.contains(name) {
                        continue;
                    }
                    let held = lines.iter().map(|line| &*line.graph);
                    let held = held.chain(layers.iter().map(|graph| &**graph));
                    for (_, names) in held
                        .chain([builtin_graph()])
                        .flat_map(|held| held.concluding(name))
                    {
                        queue.extend(names.reads().filter(|name| !seen.contains(*name)).cloned());
                    }
                }
            }
            if waited {
                break;
            }
            waited = true;
            let mut waiting = Vec::with_capacity(own.size());
            for name in own.concluded() {
                let stays = |rule: &Entity| !leaving(rule);
                let held = lines.iter().map(|line| &*line.graph);
                let mut held = held.chain(layers.iter().map(|graph| &**graph));
                let derived = builtin_graph().concluding(name).next().is_some()
                    || held.any(|held| held.concluding(name).any(|(rule, _)| stays(rule)));
                if derived || collection_half(name) {
                    continue;
                }
                waiting.push(name.clone());
            }
            let mut missing = Vec::new();
            for (at, line) in lines.iter().enumerate() {
                let names = waiting.iter().filter(|name| !line.graph.probed(name));
                missing.extend(names.map(|name| (at, name.clone())));
            }
            if !missing.is_empty() {
                // One this replica can neither read nor fetch now is no
                // reason to refuse the commit, nor to judge it by less than
                // the rules that are here.
                let (view, unheld) = self.noting_unheld();
                let found = view.look_up(&missing, reads_attr).await;
                if let Some(found) = unheld.pass(found)? {
                    for ((line, name), found) in missing.into_iter().zip(found) {
                        lines[line].more().probe(&name, found);
                    }
                }
            }
            for name in &waiting {
                let held = lines.iter().map(|line| &*line.graph);
                let held = held.chain(layers.iter().map(|graph| &**graph));
                for (_, names) in held.flat_map(|held| held.awaiting(name)) {
                    let names = names.every();
                    queue.extend(names.filter(|name| !seen.contains(*name)).cloned());
                }
            }
            if queue.is_empty() {
                break;
            }
        }

        let mut graphs = Vec::with_capacity(lines.len() + layers.len());
        for mut line in lines {
            if !line.kept {
                Arc::make_mut(&mut line.graph).fold();
                line.cache.record_graph(line.at, line.graph.clone());
            }
            graphs.push(line.graph);
        }
        #[cfg(test)]
        self.assert_held(&graphs, own).await;
        graphs.append(&mut layers);
        Ok(graphs)
    }

    /// Read where the `reads` index of each of `lines` lists what `own`
    /// concludes, and no rule found there: what is not held is fetched.
    async fn reach_reads(&self, lines: &[LineGraph], own: &RuleGraph) {
        let asked = lines.iter().zip(&self.sources).flat_map(|(line, source)| {
            let asked = |name: &&Arc<str>| !collection_half(name) && !line.graph.probed(name);
            let names = own.concluded().filter(asked);
            names.map(move |name| (source, name))
        });
        join_all(asked.map(|(source, name)| async move {
            if let Ok(on) = format!("on:{name}").parse::<Entity>() {
                let selector = Selector::new().the(reads_attr()).is(Value::Entity(on));
                let _ = self.select_tree(source, selector).await;
            }
        }))
        .await;
    }

    /// The rules each of `asked`, a line and a name, is listed under there
    /// by the index `the`: their bodies, read at once, and each judged. The
    /// names of one line stand together in `asked`.
    ///
    /// Read by the index's own key and by each body's, and with no hint
    /// that the rest of the rules is worth fetching, unlike a query's rule
    /// discovery ([`durable_rule_entities`](Self::durable_rule_entities)).
    async fn look_up(
        &self,
        asked: &[(usize, Arc<str>)],
        the: fn() -> CorpusRelation,
    ) -> Result<Vec<Bodies>, EvaluationError> {
        let mut listed = Vec::with_capacity(asked.len());
        for names in asked.chunk_by(|(line, _), (next, _)| line == next) {
            let source = &self.sources[names[0].0];
            let found = try_join_all(names.iter().map(|(_, name)| async move {
                // A name no entity spells is one no index lists.
                let Ok(on) = format!("on:{name}").parse::<Entity>() else {
                    return Ok(Vec::new());
                };
                let selector = Selector::new().the(the()).is(Value::Entity(on));
                self.select_tree(source, selector).await
            }));
            let found = found
                .await
                .map_err(|e| EvaluationError::Store(format!("rule index lookup: {e:?}")))?;
            listed.extend(found.into_iter().map(|facts| {
                let rules = facts.into_iter().map(|fact| fact.of);
                (source, rules.collect::<Vec<Entity>>())
            }));
        }
        try_join_all(listed.into_iter().map(|(source, rules)| async move {
            let bodies = try_join_all(
                rules
                    .into_iter()
                    .map(|rule| async move { self.stored_sources(source, &rule).await }),
            )
            .await
            .map_err(|e| EvaluationError::Store(format!("rule source lookup: {e:?}")))?;
            Ok(self.judged_bodies(bodies.into_iter().flatten(), true))
        }))
        .await
    }

    /// The names the rule indexes of `source` list, and none of the rules
    /// under them: each index's where it lists no more than [`LISTED`], and
    /// where this replica holds it, since nothing is fetched for it when a
    /// commit needs its own names alone. A commit then asks about those by
    /// their keys, and otherwise about none that is not listed, so commit
    /// after commit of rules nothing reaches asks a small line once.
    async fn lists(&self, source: &Source) -> Lists {
        let held = Local(self.env);
        let reads: &dyn TreeEnv = &held;
        // An index is keyed by value first, so both stand in the one range
        // of what a rule names, and are read together.
        let end = |end: &str| end.parse::<Entity>().ok().map(Value::Entity);
        let (Some(first), Some(last)) = (end("on:0"), end("on:~")) else {
            return Lists::default();
        };
        let names = Selector::new().is_between(first, last);
        let view = || crate::Select::from_view(source.as_view(), names.clone());
        // By the estimate its two ends give, so that no more of a large one
        // is read. Most rules read what they conclude, or more.
        let estimate = view().estimate(reads).await.ok().flatten();
        if estimate.is_some_and(|rules| rules > LISTED) {
            return Lists::default();
        }
        let Ok(mut rows) = view().execute_boxed(reads).await else {
            return Lists::default();
        };
        let (derives, read) = (derives_attr(), reads_attr());
        let listed = || Some((hashbrown::HashSet::new(), LISTED));
        let (mut concluded, mut asked) = (listed(), listed());
        while let Some(row) = rows.next().await {
            // A row that does not read as a fact is one no rule is under.
            let fact = match row.map(|row| row.to_owned()) {
                Err(_) => return Lists::default(),
                Ok(Err(DialogCorpusError::CorruptEntry(_))) => continue,
                Ok(Err(_)) => return Lists::default(),
                Ok(Ok(fact)) => fact,
            };
            let list = match &fact.the {
                the if *the == derives => &mut concluded,
                the if *the == read => &mut asked,
                _ => continue,
            };
            let Some((names, left)) = list else {
                continue;
            };
            if *left == 0 {
                *list = None;
                if concluded.is_none() && asked.is_none() {
                    break;
                }
                continue;
            }
            *left -= 1;
            if let Value::Entity(on) = &fact.is
                && let Some(name) = on.as_str().strip_prefix("on:")
            {
                names.insert(name.into());
            }
        }
        Lists {
            derives: concluded.map(|(names, _)| names),
            reads: asked.map(|(names, _)| names),
        }
    }

    /// The rules held in the memory of the layers here, one graph each: the
    /// overlays that hold any and the staged layers.
    fn layer_graphs(&self) -> Vec<Arc<RuleGraph>> {
        let selector = Selector::new().the(source_attr());
        let mut graphs = Vec::new();
        let cache = self
            .sources
            .first()
            .map(|source| source.as_view().rule_cache());
        let mut layer =
            |at: &dyn Fn() -> Option<RulesAt>, bodies: &dyn Fn() -> Vec<Fact>, held: bool| {
                let Some(named) = at() else { return };
                let kept = cache.as_ref().and_then(|cache| cache.graph(&named));
                #[cfg(test)]
                if let Some(graph) = &kept {
                    let built = self.graph_of(bodies(), held);
                    if at().as_ref() == Some(&named) {
                        assert_eq!(
                            graph.held(),
                            built.held(),
                            "a kept rule graph must be the one its layer holds"
                        );
                    }
                }
                graphs.push(kept.unwrap_or_else(|| {
                    let graph = Arc::new(self.graph_of(bodies(), held));
                    // An overlay is live: what was scanned may be later than
                    // what was named, and is kept only where it is not.
                    if let Some(cache) = &cache
                        && at().as_ref() == Some(&named)
                    {
                        cache.record_graph(named, graph.clone());
                    }
                    graph
                }));
            };
        for overlay in self.overlays() {
            let at = || overlay.rules().map(RulesAt::Memory);
            layer(&at, &|| overlay.scan(&selector), false);
        }
        for staged in self.rule_layers() {
            let at = || staged.rules().map(RulesAt::Staged);
            layer(&at, &|| staged.scan(&selector), true);
        }
        graphs
    }

    /// The graph of the rules `bodies` are, `held` as
    /// [`stored_judged`](Self::stored_judged) takes it.
    fn graph_of(&self, bodies: Vec<Fact>, held: bool) -> RuleGraph {
        RuleGraph::of(self.judged_bodies(bodies, held))
    }

    /// What each entity `facts` hold bodies of is ([`own_body`]), each body
    /// judged as [`stored_judged`](Self::stored_judged) does.
    fn judged_bodies(&self, facts: impl IntoIterator<Item = Fact>, held: bool) -> Bodies {
        let mut bodies: Vec<(Entity, Value)> = facts
            .into_iter()
            .filter(|fact| is_body(&fact.is))
            .map(|fact| (fact.of, fact.is))
            .collect();
        // Those of one entity are ordered as they are judged ([`own_body`]).
        bodies.sort_by(|(a, _), (b, _)| a.cmp(b));
        let mut bodies = bodies.into_iter().peekable();
        let mut found = Vec::new();
        while let Some((rule, first)) = bodies.next() {
            let mut there = vec![first];
            while let Some((_, other)) = bodies.next_if(|(of, _)| *of == rule) {
                there.push(other);
            }
            let several = there.len() > 1;
            let judged = self.own(&rule, there, held);
            found.extend(judged.map(|judged| Body {
                rule,
                judged,
                several,
            }));
        }
        found
    }

    /// This environment, noting what it does not hold as
    /// [`noting_unheld`](Self::noting_unheld) does, and taking what rules
    /// derive from `graphs`, which were asked about the rules `own`
    /// ([`rules_around`](Self::rules_around)), rather than from every
    /// line's whole index: what is asked of it is about `own`, and so about
    /// names the graphs were asked about.
    pub(crate) fn deriving(&self, graphs: &[Arc<RuleGraph>], own: &RuleGraph) -> (Self, Unreached) {
        let mut derived = HashSet::new();
        let held = graphs
            .iter()
            .map(|graph| &**graph)
            .chain([builtin_graph(), own]);
        for name in held.flat_map(RuleGraph::concluded) {
            derived.insert(name.to_string());
        }
        let unheld = Unreached::default();
        let mut view = self.clone();
        view.verdict = Some(Arc::new(Verdict {
            judged: None,
            unheld: unheld.0.clone(),
            derived: Some(Arc::new(derived)),
        }));
        (view, unheld)
    }

    /// The rules `graphs` hold that wait for what `own` concludes, read
    /// where they are held: those of them that [count](Self::counts). A
    /// graph holds others too, where a commit before this one met them.
    pub(crate) async fn awaiting(
        &self,
        graphs: &[Arc<RuleGraph>],
        own: &RuleGraph,
    ) -> Result<Vec<DeductiveRule>, EvaluationError> {
        let mut waiting: BTreeSet<&Entity> = BTreeSet::new();
        for name in own.concluded() {
            let rules = graphs.iter().flat_map(|graph| graph.awaiting(name));
            waiting.extend(rules.map(|(rule, _)| rule));
        }
        let mut found = Vec::with_capacity(waiting.len());
        for rule in waiting {
            let selector = source_selector(rule);
            let mut bodies = Vec::new();
            for source in &self.sources {
                let facts = self
                    .stored_sources(source, rule)
                    .await
                    .map_err(|e| EvaluationError::Store(format!("rule source lookup: {e:?}")))?;
                bodies.extend(self.judged_bodies(facts, true));
            }
            for overlay in self.overlays() {
                bodies.extend(self.judged_bodies(overlay.scan(&selector), false));
            }
            for staged in self.rule_layers() {
                bodies.extend(self.judged_bodies(staged.scan(&selector), true));
            }
            let rule = bodies.into_iter().find_map(|body| match body.judged {
                Ok(Hydrated::Deductive(rule)) => Some(rule),
                _ => None,
            });
            if let Some(rule) = rule
                && self.counts(&rule).await?
            {
                found.push(rule);
            }
        }
        Ok(found)
    }

    /// Note the relation `input` selects facts of, for a test to read.
    #[cfg(test)]
    fn note_selected(&self, input: &Selector<Constrained>) {
        if let (Some(source), Some(the)) = (self.sources.first(), input.attribute()) {
            let cache = source.as_view().rule_cache();
            cache.selected.lock().insert(the.to_string());
        }
    }

    /// Whether a test has a typed read evaluate the rules of every type.
    #[cfg(test)]
    fn untyped(&self) -> bool {
        let cache = self.sources.first().map(|s| s.as_view().rule_cache());
        cache.is_some_and(|cache| cache.untyped.load(AtomicOrdering::Relaxed))
    }

    /// Whether this crate's tests compare what a commit was judged by, and
    /// what is said of one rule, with what every rule held says, which reads
    /// them all and remembers it: a test counting what a commit or a read
    /// does turns it off.
    #[cfg(test)]
    fn compares(&self) -> bool {
        let cache = self.sources.first().map(|s| s.as_view().rule_cache());
        cache.is_none_or(|cache| !cache.uncompared.load(AtomicOrdering::Relaxed))
    }

    /// Assert that `graphs`, one a line, are the ones the lines hold: each
    /// holds what the names it was asked about are looked up as afresh.
    #[cfg(test)]
    async fn assert_held(&self, graphs: &[Arc<RuleGraph>], own: &RuleGraph) {
        if !self.compares() {
            return;
        }
        for (line, graph) in graphs.iter().enumerate() {
            let mut fresh = RuleGraph::default();
            let of = |names: hashbrown::HashSet<Arc<str>>| -> Vec<_> {
                names.into_iter().map(|name| (line, name)).collect()
            };
            let (looked, probed) = graph.asked(own);
            let (looked, probed) = (of(looked), of(probed));
            let (Ok(derives), Ok(reads)) = (
                self.look_up(&looked, derives_attr).await,
                self.look_up(&probed, reads_attr).await,
            ) else {
                continue;
            };
            for ((_, name), found) in looked.iter().zip(derives) {
                fresh.look(name, found);
            }
            for ((_, name), found) in probed.iter().zip(reads) {
                fresh.probe(name, found);
            }
            assert_eq!(
                graph.held(),
                fresh.held(),
                "a kept rule graph must be the one its line holds"
            );
        }
    }

    /// Assert that the verdict `caused` on a commit writing `rules`, `None`
    /// too where the rule graph cleared it (`cleared`, counted), is the one
    /// the program gives over every rule held.
    #[cfg(test)]
    pub(crate) async fn assert_judged(
        &self,
        layers: Vec<Staged>,
        rules: Vec<DeductiveRule>,
        caused: &Option<(Entity, RuleError)>,
        cleared: bool,
    ) {
        if let Some(source) = self.sources.first().filter(|_| cleared) {
            let cache = source.as_view().rule_cache();
            cache.cleared.fetch_add(1, AtomicOrdering::Relaxed);
        }
        if !self.compares() {
            return;
        }
        let (view, _) = self.noting_unheld();
        let Ok(every) = view.every_rule().await else {
            return;
        };
        let mut waiting = Vec::new();
        for rule in every {
            if !rule.needs().is_empty() && matches!(view.counts(&rule).await, Ok(true)) {
                waiting.push(rule);
            }
        }
        let (view, _) = self.noting_unheld();
        if let Ok(whole) = view.commits_recursion(layers, rules, &waiting).await {
            assert_eq!(
                *caused, whole,
                "a commit is judged as every rule held says (cleared: {cleared})"
            );
        }
    }

    /// The program reachable from `roots`, each resolved to its rules of
    /// every type: one walk, so what several roots reach is read once.
    async fn program_from(&self, roots: &[ConceptDescriptor]) -> Result<Program, EvaluationError> {
        let plan_cache = PlanCache::default();
        let resolved = try_join_all(roots.iter().map(|root| {
            let plan_cache = plan_cache.clone();
            async move {
                let (bundle, every) = self
                    .resolve_bundles(root, plan_cache, &mut Vec::new())
                    .await?;
                Ok::<_, EvaluationError>((
                    ProgramAnalysis::node(root),
                    root.clone(),
                    every.map_or(bundle, |every| *every),
                ))
            }
        }))
        .await?;
        self.program(resolved).await
    }

    /// The program analysis over the rule set reachable from `root`, whose
    /// rules `root_bundle` holds.
    async fn program_analysis(
        &self,
        root: &ConceptDescriptor,
        root_bundle: &ConceptRules,
    ) -> Result<Arc<ProgramAnalysis>, EvaluationError> {
        Ok(self.program_of(root, root_bundle).await?.analysis())
    }

    /// The rule set reachable from `root`, whose rules `root_bundle`
    /// holds.
    fn program_of(
        &self,
        root: &ConceptDescriptor,
        root_bundle: &ConceptRules,
    ) -> impl Future<Output = Result<Program, EvaluationError>> {
        let mut entries = Vec::new();
        entries.extend([(
            ProgramAnalysis::node(root),
            root.clone(),
            root_bundle.clone(),
        )]);
        self.program(entries)
    }

    /// The rule set reachable from the concepts `entries` holds, each once,
    /// by its node, with its rules:
    /// every concept referenced (transitively) by a resolved rule's
    /// concept premises contributes its own resolved rules, so
    /// cycles that span concepts — including ones closed entirely by
    /// durable rules — are visible.
    ///
    /// Per-concept rule discovery is head-cached
    /// ([`durable_rules`](Self::durable_rules)), so the walk is
    /// cheap after the first query at a given head.
    async fn program(
        &self,
        mut entries: Vec<(Entity, ConceptDescriptor, ConceptRules)>,
    ) -> Result<Program, EvaluationError> {
        // What each rule's body reads, as the analysis draws its edges
        // (`ProgramAnalysis::reads`): a concept premise's concept, and an
        // installed rule's attribute premise's relation and the keyed
        // collection it reads an entry of, each where some rule derives
        // it, since evaluation reads what no rule derives as the facts
        // written and reaches no rule through it. Following only concept
        // premises would leave a cycle through an attribute premise seen
        // from one end alone, and the end that does not see it would
        // evaluate it top-down. A concept's implicit rule reads every
        // derived attribute through a concept premise, so its attribute
        // premises reach no rule, and a walk meeting no installed rule
        // asks nothing of the derived relations.
        async fn referenced(
            env: &QueryEnv<'_>,
            seen: &HashSet<Entity>,
            bundle: &ConceptRules,
            queue: &mut Vec<ConceptDescriptor>,
        ) -> Result<(), EvaluationError> {
            let implicit = bundle.rules().count() - bundle.installed().len();
            for rule in bundle.rules().take(implicit) {
                for premise in rule.analysis().premises() {
                    if let Premise::Assert(Proposition::Concept(query))
                    | Premise::Unless(Negation(Proposition::Concept(query))) = premise
                    {
                        queue.push(query.predicate.clone());
                    }
                }
            }
            // A rule whose attribute premises all read written facts
            // reaches no rule through them: its concept premises are
            // walked, and nothing is asked of the derived relations.
            let known = |node: &Entity| seen.contains(node);
            if !bundle
                .installed()
                .iter()
                .any(ProgramAnalysis::reads_relations)
            {
                for rule in bundle.installed() {
                    queue.extend(ProgramAnalysis::reads(rule, &|_| false, &|_| false, &known));
                }
                return Ok(());
            }
            let (read, underived) = env
                .asking_derives(|derives| {
                    let underived = RefCell::new(BTreeSet::new());
                    let derives = |name: &str| {
                        let derived = derives(name);
                        if !derived {
                            underived.borrow_mut().insert(name.to_string());
                        }
                        derived
                    };
                    let derived = |the: &The| derives_name(the).is_some_and(|name| derives(&name));
                    let read = bundle
                        .installed()
                        .iter()
                        .flat_map(|rule| ProgramAnalysis::reads(rule, &derives, &derived, &known))
                        .collect::<Vec<_>>();
                    (read, underived.into_inner())
                })
                .await?;
            queue.extend(read);
            // The first rule that derives one of these may close a cycle, and
            // be left out for it. So its key is rule demand, though the body
            // may stop before it reads the relation. A commit's verdict keeps
            // no rule set and is no live query.
            if env.verdict_on().is_none() && !underived.is_empty() {
                let manifest = &env.format().await?.manifest;
                for name in &underived {
                    if let Ok(on) = format!("on:{name}").parse() {
                        env.read_rules(&Index::Deriving.selector(&on), manifest);
                    }
                }
            }
            Ok(())
        }

        let mut seen = HashSet::new();
        let mut queue = Vec::new();
        // The analysis reads premises and never plans, so what is resolved
        // here shares a root's plan cache.
        let plan_cache = entries
            .first()
            .map(|(_, _, bundle)| bundle.plan_cache().clone())
            .unwrap_or_default();

        seen.extend(entries.iter().map(|(node, _, _)| node.clone()));
        for (_, descriptor, bundle) in &entries {
            referenced(self, &seen, bundle, &mut queue).await?;
            self.beside(descriptor, bundle, &mut queue).await?;
        }

        // Level by level: everything a frontier references is known
        // needed, so each level's concepts resolve their rules
        // concurrently instead of paying one round trip per concept.
        // Only closure depth remains a sequential cost, and the span
        // hints `durable_rules` emits usually make deeper levels local.
        while !queue.is_empty() {
            let mut frontier = Vec::new();
            while let Some(descriptor) = queue.pop() {
                let entity = ProgramAnalysis::node(&descriptor);
                if seen.insert(entity.clone()) {
                    frontier.push((entity, descriptor));
                }
            }
            let resolved = try_join_all(frontier.into_iter().map(|(entity, descriptor)| {
                let plan_cache = plan_cache.clone();
                async move {
                    // A relation's node takes the rules of every type
                    // of it, as a read under no type does: the graph
                    // over-approximates what a typed read evaluates, so
                    // no cycle through another type's rules is missed.
                    let (bundle, every) = self
                        .resolve_bundles(&descriptor, plan_cache, &mut Vec::new())
                        .await?;
                    Ok::<_, EvaluationError>((
                        entity,
                        descriptor,
                        every.map_or(bundle, |every| *every),
                    ))
                }
            }))
            .await?;
            for (entity, descriptor, bundle) in resolved {
                referenced(self, &seen, &bundle, &mut queue).await?;
                self.beside(&descriptor, &bundle, &mut queue).await?;
                entries.push((entity, descriptor, bundle));
            }
        }

        // A test hides the rules of a relation from the analysis, as a
        // cycle the analysis cannot see would be, to check what a read
        // going round it does.
        #[cfg(any(test, feature = "helpers"))]
        if let Some(cache) = self
            .sources
            .first()
            .map(|source| source.as_view().rule_cache())
        {
            let hidden = cache.hidden();
            for (entity, _, bundle) in entries.iter_mut() {
                if hidden.contains(entity) {
                    let unseen: Vec<Quarantine> = bundle
                        .installed()
                        .iter()
                        .filter_map(DeductiveRule::compiled_identity)
                        .map(|rule| Quarantine {
                            held: bundle.held_as(&rule),
                            rule,
                            concept: entity.clone(),
                            reason: QuarantineReason::Cycle {
                                cycle: Vec::new(),
                                tested: None,
                            },
                        })
                        .collect();
                    *bundle = bundle.clone().without(&unseen);
                }
            }
        }

        // The attribute concepts some rule derives: what a concept the
        // walk never resolved would read through.
        let derived: HashSet<Entity> = entries
            .iter()
            .filter(|(_, descriptor, bundle)| {
                descriptor.attribute_field().is_some() && !bundle.installed().is_empty()
            })
            .map(|(entity, _, _)| entity.clone())
            .collect();

        Ok(Program { entries, derived })
    }
}

/// A cycle through an absence test that a commit closes.
enum Closed {
    /// It puts a value deeper each time round.
    Deepens(Deepening),
    /// A rule asks of a relation on it what its rows do not keep, and this one
    /// is set aside.
    Asks(Quarantine),
    /// The concepts of any other, sorted, and its plainest test.
    Tests(Vec<Entity>, Option<Tested>),
}

/// The rules reachable from some concepts, by the node each concept is
/// analysed as.
#[derive(Clone)]
pub(crate) struct Program {
    entries: Vec<(Entity, ConceptDescriptor, ConceptRules)>,
    /// The relations, by node, some rule derives.
    derived: HashSet<Entity>,
}

impl Program {
    /// The node of the concept the rules were walked from first.
    fn root(&self) -> Entity {
        self.entries[0].0.clone()
    }

    /// What gives the facts of each relation, by its node, where that is one
    /// rule alone or none.
    fn sources(&self) -> HashMap<Entity, FactSource> {
        let sources = self
            .entries
            .iter()
            .filter_map(|(node, descriptor, bundle)| {
                descriptor.attribute_field()?;
                let source = match (bundle.exact(), bundle.installed()) {
                    (None, []) if !bundle.reads_an_entry() => FactSource::Written,
                    (Some(_), [head, ..]) => {
                        FactSource::Rule(Box::new(head.origin()?.rule.clone()))
                    }
                    _ => return None,
                };
                Some((node.clone(), source))
            });
        sources.collect()
    }

    /// The program analysis of these rules.
    fn analysis(self) -> Arc<ProgramAnalysis> {
        Arc::new(ProgramAnalysis::analyze_with(
            self.entries
                .iter()
                .map(|(entity, _, bundle)| (entity, bundle)),
            self.derived,
        ))
    }

    /// The relations on a cycle of these rules, with the types the cycle
    /// gives each.
    pub(crate) fn typed_cycles(&self) -> Vec<TypedCycle> {
        ProgramAnalysis::typed_cycles(
            self.entries
                .iter()
                .map(|(entity, _, bundle)| (entity, bundle)),
            &self.derived,
        )
    }

    /// The cycles of these rules that by some way round make a value deeper
    /// ([`ProgramAnalysis::deepening`]).
    fn deepening(&self) -> Vec<Deepening> {
        ProgramAnalysis::deepening(
            self.entries
                .iter()
                .map(|(entity, _, bundle)| (entity, bundle)),
            &self.derived,
        )
    }

    /// The entities the branch holds `rules` under, sorted, without those
    /// `written`.
    fn held_of(&self, rules: &BTreeSet<Entity>, written: &Written) -> Vec<Entity> {
        let written: HashSet<Entity> = written.0.iter().map(DeductiveRule::this).collect();
        let held: BTreeSet<Entity> = self
            .installed()
            .filter(|(rule, ..)| rules.contains(rule))
            .flat_map(|(rule, _, bundle)| bundle.held_as(&rule))
            .filter(|rule| !written.contains(rule))
            .collect();
        held.into_iter().collect()
    }

    /// The rules left out of the cycles typed twice, of those that pass
    /// through no absence test ([`ProgramAnalysis::typing_twice`]).
    fn typing_twice(&self) -> Vec<Quarantine> {
        ProgramAnalysis::typing_twice(
            self.entries
                .iter()
                .map(|(entity, _, bundle)| (entity, bundle)),
            &self.derived,
        )
    }

    /// Of the rules held that answer nothing, those that the rules
    /// `written` are refused for: with them gone too, `whole`, the program
    /// after the commit, is typed twice by nothing written. As few as
    /// that takes; none where rules that answer refuse it.
    ///
    /// One answers nothing where reads set it aside for a cycle through an
    /// absence test, or where it waits for a relation in `held`, the
    /// program without what is written, and is in force in `whole`. `held`
    /// is walked from every concept of `whole`, so a rule in force is in it.
    fn idle_causing(held: &Self, whole: &Self, written: &Written) -> Vec<Entity> {
        let aside = held.typing_twice();
        let known: HashSet<Entity> = held.installed().map(|(rule, ..)| rule).collect();
        let written: HashSet<Entity> = written.0.iter().map(DeductiveRule::this).collect();
        let waited = whole.installed().filter_map(|(rule, node, bundle)| {
            let stored = bundle.held_as(&rule);
            let waited =
                !known.contains(&rule) && stored.iter().all(|rule| !written.contains(rule));
            waited.then(|| Quarantine {
                held: stored,
                rule,
                concept: node.clone(),
                reason: QuarantineReason::Cycle {
                    cycle: Vec::new(),
                    tested: None,
                },
            })
        });
        let absent = held.clone().analysis().quarantined().to_vec();
        let mut idle: Vec<Quarantine> = absent
            .into_iter()
            .filter(|idle| matches!(idle.reason, QuarantineReason::Cycle { .. }))
            .chain(waited)
            .filter(|idle| aside.iter().all(|aside| aside.rule != idle.rule))
            .collect();
        idle.sort_by(|a, b| (&a.held, &a.rule).cmp(&(&b.held, &b.rule)));
        idle.dedup_by(|a, b| a.rule == b.rule);
        let refused = |gone: &[Quarantine]| {
            // With them gone, one left out for them may answer.
            let held = held.without(gone);
            let aside = held.typing_twice();
            let before = held.without(&aside).typed_cycles();
            let after = whole.without(gone).without(&aside).typed_cycles();
            TypedCycle::caused(&after, &before).is_some()
        };
        if idle.is_empty() || refused(&idle) {
            return Vec::new();
        }
        let mut needed: Vec<Quarantine> = Vec::new();
        while refused(&needed) {
            // The first that, gone with those before it, leaves nothing to
            // refuse.
            let (mut least, mut most) = (0, idle.len());
            while most - least > 1 {
                let taken = least + (most - least) / 2;
                let gone = [&needed[..], &idle[..taken]].concat();
                match refused(&gone) {
                    true => least = taken,
                    false => most = taken,
                }
            }
            needed.push(idle[most - 1].clone());
            idle.truncate(most - 1);
        }
        let stored: BTreeSet<Entity> = needed.into_iter().flat_map(|rule| rule.held).collect();
        stored.into_iter().collect()
    }

    /// Each installed rule, by identity, with the concept it is held for.
    fn installed(&self) -> impl Iterator<Item = (Entity, &Entity, &ConceptRules)> {
        self.entries.iter().flat_map(|(node, _, bundle)| {
            let rules = bundle.installed().iter();
            rules.filter_map(move |rule| Some((rule.compiled_identity()?, node, bundle)))
        })
    }

    /// These rules without those `aside` names.
    fn without(&self, aside: &[Quarantine]) -> Cow<'_, Self> {
        if aside.is_empty() {
            return Cow::Borrowed(self);
        }
        let entries = self.entries.iter().map(|(node, descriptor, bundle)| {
            let bundle = bundle.clone().without(aside);
            (node.clone(), descriptor.clone(), bundle)
        });
        Cow::Owned(Self {
            entries: entries.collect(),
            derived: self.derived.clone(),
        })
    }

    /// The concepts to walk from to learn how other rules type the
    /// relations `typed` types twice.
    pub(crate) fn roots_of(&self, typed: &[TypedCycle]) -> Vec<ConceptDescriptor> {
        let twice: HashSet<&Entity> = typed
            .iter()
            .filter(|cycle| cycle.is_typed_twice())
            .map(TypedCycle::concept)
            .collect();
        self.entries
            .iter()
            .filter(|(node, _, _)| twice.contains(node))
            .map(|(_, descriptor, _)| descriptor.clone())
            .collect()
    }
}

impl Branch {
    /// Open a query over this branch.
    ///
    /// Returns a [`QueryLayer`] rooted at the branch. Use
    /// [`with`](QueryLayer::with) to fold in a [`Statement`]'s
    /// changes, [`join`](QueryLayer::join) to add another branch or a
    /// [`Changes`] overlay, then [`select`](QueryLayer::select) +
    /// `.perform(&env)`. Schema metadata is auto-injected at perform
    /// time — no manual overlay needed.
    pub fn query(&self) -> QueryLayer<'_> {
        QueryLayer::from(self)
    }

    /// Open a query over this branch with `statement` folded into the
    /// overlay in one step. Shorthand for `self.query().with(stmt)`.
    pub fn with<S: Statement>(&self, statement: S) -> QueryLayer<'_> {
        self.query().with(statement)
    }
}

/// Layered deductive-rule resolution — exhaustive coverage of the
/// caching invariants. Each test isolates one behaviour the durable
/// (committed, head-cached) and transient (overlay, fresh) layers must
/// satisfy.
mod keys;
mod laid;
pub(crate) mod nearby;
pub(crate) use keys::KeysRequest;
#[cfg(test)]
pub(crate) use keys::rows_in_order;
pub use keys::{CollectionKeys, KeysQuery};
use laid::{LaidChanges, Under};
use nearby::Nearby;

#[cfg(test)]
mod rule_tests {
    use dialog_effects::archive::Load as ArchiveLoad;
    use dialog_effects::blob::Load as BlobLoad;
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use super::*;
    use crate::helpers::{Counting, arrive, connect, test_repo};
    use crate::{Branch, Repository, Transaction};
    use dialog_corpus::Update as _;
    use dialog_credentials::Credential;
    use dialog_peer::helpers::test_session_with_peer;
    use dialog_peer::{Peer, Session};
    use dialog_query::concept::descriptor::{ConceptConclusion, ConceptDescriptor};
    use dialog_query::concept::query::ConceptQuery;
    use dialog_query::rule::DeductiveRuleDescriptor;
    use dialog_query::{DeductiveRule, Parameters, Term, the};
    use dialog_storage::provider::storage::VolatileSpace;

    /// Conclusion concept `employee` (one `name` field). Derived — no
    /// `employee` fact is ever written; rows come only from rules.
    fn employee_descriptor() -> ConceptDescriptor {
        serde_json::from_value(serde_json::json!({
            "with": { "name": { "the": "org/employee-name", "as": "text:" } }
        }))
        .expect("employee descriptor parses")
    }

    /// A deductive rule: an `employee` is anyone with an
    /// `org/person-name` fact, projected as `employee-name`.
    fn employee_from_person() -> DeductiveRule {
        rule_with_person_attr("org/person-name")
    }

    /// Same shape but reading a different person attribute — a *distinct*
    /// rule body, so a distinct content-addressed identity.
    fn rule_with_person_attr(attr: &str) -> DeductiveRule {
        let json = serde_json::json!({
            "deduce": { "with": { "name": { "the": "org/employee-name", "as": "text:" } } },
            "when": [{
                "assert": { "with": { "name": { "the": attr, "as": "text:" } } },
                "where": {
                    "this": { "?": { "name": "this" } },
                    "name": { "?": { "name": "name" } }
                }
            }]
        });
        let d: DeductiveRuleDescriptor = serde_json::from_value(json).expect("descriptor parses");
        d.compile().expect("rule compiles")
    }

    /// Query `employee` and return the derived entities.
    async fn query_employees<Env>(branch: &Branch, operator: &Env) -> anyhow::Result<Vec<Entity>>
    where
        Env: Provider<BlobRead>
            + dialog_capability::Provider<Get>
            + dialog_capability::Provider<Put>
            + dialog_capability::Provider<Resolve>
            + dialog_capability::Provider<Identify>
            + dialog_capability::Provider<ArchiveLoad>
            + Provider<nodes::Read<CorpusNode>>
            + Provider<nodes::Preload<CorpusNode>>
            + ConditionalSync
            + Provider<nodes::Write<CorpusNode>>
            + ConditionalSync
            + dialog_capability::Provider<BlobLoad>
            + dialog_capability::Provider<dialog_corpus::Preload>
            + dialog_capability::Provider<dialog_corpus::Speculation>
            + dialog_capability::Provider<Fork<RemoteSite, Resolve>>
            + Holds
            + ConditionalSync
            + 'static,
    {
        let mut terms = Parameters::new();
        terms.insert("this".into(), Term::var("this"));
        terms.insert("name".into(), Term::var("name"));
        let query = ConceptQuery {
            predicate: employee_descriptor(),
            terms,
        };
        let rows: Vec<ConceptConclusion> = branch
            .query()
            .select(query)
            .perform(operator)
            .try_vec()
            .await?;
        Ok(rows.iter().map(|c| c.entity().clone()).collect())
    }

    /// Query `employee` through a transaction's view.
    async fn transaction_employees(
        tx: &Transaction<&Branch>,
        operator: &Peer<VolatileSpace, Session>,
    ) -> anyhow::Result<Vec<Entity>> {
        let mut terms = Parameters::new();
        terms.insert("this".into(), Term::var("this"));
        terms.insert("name".into(), Term::var("name"));
        let rows: Vec<ConceptConclusion> = tx
            .query()
            .select(ConceptQuery {
                predicate: employee_descriptor(),
                terms,
            })
            .perform(operator)
            .try_vec()
            .await?;
        Ok(rows.iter().map(|c| c.entity().clone()).collect())
    }

    /// Query `staff` (one `name` field over `org/staff-name`) and return
    /// the derived entities.
    async fn staff(
        branch: &Branch,
        operator: &Peer<VolatileSpace, Session>,
    ) -> anyhow::Result<Vec<Entity>> {
        let mut terms = Parameters::new();
        terms.insert("this".into(), Term::var("this"));
        terms.insert("name".into(), Term::var("name"));
        let predicate: ConceptDescriptor = serde_json::from_value(serde_json::json!({
            "with": { "name": { "the": "org/staff-name", "as": "text:" } }
        }))?;
        let rows: Vec<ConceptConclusion> = branch
            .query()
            .select(ConceptQuery { predicate, terms })
            .perform(operator)
            .try_vec()
            .await?;
        Ok(rows.iter().map(|c| c.entity().clone()).collect())
    }

    /// A concept over `org/person-name` under the field `field`.
    fn person_under(field: &str) -> ConceptDescriptor {
        serde_json::from_value(serde_json::json!({
            "with": { field: { "the": "org/person-name", "as": "text:" } }
        }))
        .expect("descriptor parses")
    }

    /// Names read through a concept with a single field `field`.
    async fn names_under<Env>(
        branch: &Branch,
        operator: &Env,
        field: &str,
    ) -> anyhow::Result<Vec<String>>
    where
        Env: Provider<BlobRead>
            + dialog_capability::Provider<Get>
            + dialog_capability::Provider<Put>
            + dialog_capability::Provider<Resolve>
            + dialog_capability::Provider<Identify>
            + dialog_capability::Provider<ArchiveLoad>
            + Provider<nodes::Read<CorpusNode>>
            + Provider<nodes::Preload<CorpusNode>>
            + ConditionalSync
            + Provider<nodes::Write<CorpusNode>>
            + ConditionalSync
            + dialog_capability::Provider<BlobLoad>
            + dialog_capability::Provider<dialog_corpus::Preload>
            + dialog_capability::Provider<dialog_corpus::Speculation>
            + dialog_capability::Provider<Fork<RemoteSite, Resolve>>
            + Holds
            + ConditionalSync
            + 'static,
    {
        let mut terms = Parameters::new();
        terms.insert("this".into(), Term::var("this"));
        terms.insert(field.into(), Term::var("value"));
        let query = ConceptQuery {
            predicate: person_under(field),
            terms,
        };
        let rows: Vec<ConceptConclusion> = branch
            .query()
            .select(query)
            .perform(operator)
            .try_vec()
            .await?;
        rows.iter()
            .map(|row| Ok(row.get::<String>(field)?))
            .collect()
    }

    /// A rule concluding both `employee-name` and `employee-role` from
    /// a person, as one head.
    fn employee_pair_rule() -> DeductiveRule {
        let json = serde_json::json!({
            "deduce": { "with": {
                "name": { "the": "org/employee-name", "as": "text:" },
                "role": { "the": "org/employee-role", "as": "text:" }
            }},
            "when": [{
                "assert": { "with": {
                    "name": { "the": "org/person-name", "as": "text:" },
                    "role": { "the": "org/person-role", "as": "text:" }
                }},
                "where": {
                    "this": { "?": { "name": "this" } },
                    "name": { "?": { "name": "name" } },
                    "role": { "?": { "name": "role" } }
                }
            }]
        });
        let d: DeductiveRuleDescriptor = serde_json::from_value(json).expect("descriptor parses");
        d.compile().expect("rule compiles")
    }

    /// A rule deriving one `org/<to>` attribute from one `org/<from>`
    /// attribute, both under the field `field`.
    fn projection(from: &str, to: &str, field: &str) -> DeductiveRule {
        let json = serde_json::json!({
            "deduce": { "with": { field: { "the": to, "as": "text:" } } },
            "when": [{
                "assert": { "with": { field: { "the": from, "as": "text:" } } },
                "where": {
                    "this": { "?": { "name": "this" } },
                    field: { "?": { "name": field } }
                }
            }]
        });
        let d: DeductiveRuleDescriptor = serde_json::from_value(json).expect("descriptor parses");
        d.compile().expect("rule compiles")
    }

    /// Rows of a concept with the given `(field, attribute)` columns,
    /// as `(entity, values in field order)`.
    async fn rows_of<Env>(
        branch: &Branch,
        operator: &Env,
        fields: &[(&str, &str)],
    ) -> anyhow::Result<Vec<(Entity, Vec<String>)>>
    where
        Env: Provider<BlobRead>
            + dialog_capability::Provider<Get>
            + dialog_capability::Provider<Put>
            + dialog_capability::Provider<Resolve>
            + dialog_capability::Provider<Identify>
            + dialog_capability::Provider<ArchiveLoad>
            + Provider<nodes::Read<CorpusNode>>
            + Provider<nodes::Preload<CorpusNode>>
            + ConditionalSync
            + Provider<nodes::Write<CorpusNode>>
            + ConditionalSync
            + dialog_capability::Provider<BlobLoad>
            + dialog_capability::Provider<dialog_corpus::Preload>
            + dialog_capability::Provider<dialog_corpus::Speculation>
            + dialog_capability::Provider<Fork<RemoteSite, Resolve>>
            + Holds
            + ConditionalSync
            + 'static,
    {
        let with: serde_json::Map<String, serde_json::Value> = fields
            .iter()
            .map(|(field, the)| {
                (
                    field.to_string(),
                    serde_json::json!({ "the": the, "as": "text:" }),
                )
            })
            .collect();
        let predicate: ConceptDescriptor =
            serde_json::from_value(serde_json::json!({ "with": with }))?;
        let mut terms = Parameters::new();
        terms.insert("this".into(), Term::var("this"));
        for (field, _) in fields {
            terms.insert(field.to_string(), Term::var(*field));
        }
        let rows: Vec<ConceptConclusion> = branch
            .query()
            .select(ConceptQuery { predicate, terms })
            .perform(operator)
            .try_vec()
            .await?;
        let mut out = Vec::new();
        for row in rows {
            let mut values = Vec::new();
            for (field, _) in fields {
                values.push(row.get::<String>(field)?);
            }
            out.push((row.entity().clone(), values));
        }
        out.sort_by_key(|(entity, values)| format!("{entity}{values:?}"));
        Ok(out)
    }

    /// A rule derives one relation per head attribute: a concept over
    /// one of a two-attribute head's attributes sees the derivation,
    /// though the rule was never written against it.
    #[dialog_common::test]
    async fn it_sees_a_superset_rule_from_a_subset_concept() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let alice = Entity::new()?;
        branch
            .transaction()
            .assert(
                the!("org/person-name")
                    .of(alice.clone())
                    .is("Alice".to_string()),
            )
            .assert(
                the!("org/person-role")
                    .of(alice.clone())
                    .is("admin".to_string()),
            )
            .assert(employee_pair_rule())
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        assert_eq!(
            rows_of(&branch, &operator, &[("name", "org/employee-name")]).await?,
            vec![(alice.clone(), vec!["Alice".to_string()])],
            "the name half of the head reaches a concept over the name alone"
        );
        assert_eq!(
            rows_of(&branch, &operator, &[("role", "org/employee-role")]).await?,
            vec![(alice.clone(), vec!["admin".to_string()])],
        );
        assert_eq!(
            rows_of(
                &branch,
                &operator,
                &[("name", "org/employee-name"), ("role", "org/employee-role")]
            )
            .await?,
            vec![(alice, vec!["Alice".to_string(), "admin".to_string()])],
            "and the concept the rule was written against still sees both"
        );
        Ok(())
    }

    /// Attributes derived by different rules join on the entity, as
    /// stored attributes do: neither rule knows the concept reading
    /// them together.
    #[dialog_common::test]
    async fn it_joins_attributes_derived_by_different_rules() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let alice = Entity::new()?;
        let bob = Entity::new()?;
        branch
            .transaction()
            .assert(
                the!("org/person-name")
                    .of(alice.clone())
                    .is("Alice".to_string()),
            )
            .assert(
                the!("org/person-role")
                    .of(alice.clone())
                    .is("admin".to_string()),
            )
            .assert(
                the!("org/person-name")
                    .of(bob.clone())
                    .is("Bob".to_string()),
            )
            .assert(projection("org/person-name", "org/employee-name", "name"))
            .assert(projection("org/person-role", "org/employee-role", "role"))
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        assert_eq!(
            rows_of(
                &branch,
                &operator,
                &[("name", "org/employee-name"), ("role", "org/employee-role")]
            )
            .await?,
            vec![(alice, vec!["Alice".to_string(), "admin".to_string()])],
            "bob has a derived name but no derived role, so no employee row"
        );
        Ok(())
    }

    /// A derived value competes with a stored one under the attribute's
    /// election: one value per entity leaves a cardinality-one
    /// attribute concept, and the newer standing wins.
    #[dialog_common::test]
    async fn it_elects_between_a_stored_and_a_derived_value() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let alice = Entity::new()?;
        branch
            .transaction()
            .assert(
                the!("org/employee-name")
                    .of(alice.clone())
                    .is("Stored".to_string()),
            )
            .assert(projection("org/person-name", "org/employee-name", "name"))
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        branch
            .transaction()
            .assert(
                the!("org/person-name")
                    .of(alice.clone())
                    .is("Derived".to_string()),
            )
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        assert_eq!(
            rows_of(&branch, &operator, &[("name", "org/employee-name")]).await?,
            vec![(alice.clone(), vec!["Derived".to_string()])],
            "the derived value stands as recent as the fact it came from, which is newer"
        );

        branch
            .transaction()
            .assert(
                the!("org/employee-name")
                    .of(alice.clone())
                    .is("Restored".to_string()),
            )
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        assert_eq!(
            rows_of(&branch, &operator, &[("name", "org/employee-name")]).await?,
            vec![(alice, vec!["Restored".to_string()])],
            "a newer stored value wins the election back"
        );
        Ok(())
    }

    /// Two concepts over the same attributes under different field names
    /// share an identity, since identity ignores field names. Each must
    /// still be answered by its own implicit rule: querying one first
    /// must not leave the other planned over the first one's fields.
    #[dialog_common::test]
    async fn it_answers_concepts_that_differ_only_in_field_names() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        branch
            .transaction()
            .assert(
                the!("org/person-name")
                    .of(Entity::new()?)
                    .is("Alice".to_string()),
            )
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        assert_eq!(person_under("name").this(), person_under("label").this());
        assert_eq!(
            names_under(&branch, &operator, "name").await?,
            vec!["Alice"]
        );
        assert_eq!(
            names_under(&branch, &operator, "label").await?,
            vec!["Alice"]
        );
        Ok(())
    }

    // ----- (1) committed rule resolves via the durable (tree) layer ----

    #[dialog_common::test]
    async fn it_resolves_a_committed_rule() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let alice: Entity = "id:alice".parse()?;
        branch
            .transaction()
            .assert(
                the!("org/person-name")
                    .of(alice.clone())
                    .is("Alice".to_string()),
            )
            .assert(employee_from_person())
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        // refresh handle so the durable layer sees the new head
        let branch = repo.branch("main").open().perform(&operator).await?;

        let employees = query_employees(&branch, &operator).await?;
        assert!(employees.contains(&alice), "committed rule must resolve");
        Ok(())
    }

    /// Resolving a concept's rules cold hints the whole `dialog.rule/*`
    /// region (conclusion and source spans) into the env's ambient
    /// queue: the region is committed work the moment any resolution
    /// scans it, and warming it whole makes every deeper closure
    /// level's discovery and hydration local. The query's own driven
    /// stream executes the hints, leaving nothing pending.
    ///
    /// The branch tracks a remote, since hints are only taken from a
    /// query whose lines can fetch; the remote is never reached, because
    /// every block the query reads is local.
    #[dialog_common::test]
    async fn it_hints_the_rule_region_when_resolving_cold() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let env = Counting::new(operator);
        let branch = repo.branch("main").open().perform(&env).await?;
        branch
            .transaction()
            .assert(
                the!("org/person-name")
                    .of("id:alice".parse::<Entity>()?)
                    .is("Alice".to_string()),
            )
            .assert(employee_from_person())
            .commit()
            .publish()
            .perform(&env)
            .await?;
        let site = dialog_remote_s3::Address::builder("https://s3.us-east-1.amazonaws.com")
            .region("us-east-1")
            .bucket("bucket")
            .build()?;
        let origin = connect("origin", site, repo.did(), &env).await?;
        let remote_main = origin.branch("main").open().perform(&env).await?;
        branch.set_upstream(&remote_main).perform(&env).await?;
        let branch = repo.branch("main").open().perform(&env).await?;

        env.reset();
        let employees = query_employees(&branch, &env).await?;
        assert!(
            employees.contains(&"id:alice".parse()?),
            "committed rule must resolve"
        );
        assert!(
            env.count("Preload") >= 2,
            "cold rule resolution hints the conclusion and source spans"
        );
        let queue = Provider::<Speculation>::execute(&env, ()).await;
        assert_eq!(queue.pending(), 0, "the query's own stream drove the hints");
        Ok(())
    }

    /// A query whose lines have no remote reads only local blocks, so
    /// there is nothing to warm ahead of it: it takes no hints, and
    /// resolves the same.
    #[dialog_common::test]
    async fn it_takes_no_hints_over_local_lines() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let env = Counting::new(operator);
        let branch = repo.branch("main").open().perform(&env).await?;
        branch
            .transaction()
            .assert(
                the!("org/person-name")
                    .of("id:alice".parse::<Entity>()?)
                    .is("Alice".to_string()),
            )
            .assert(employee_from_person())
            .commit()
            .publish()
            .perform(&env)
            .await?;
        let branch = repo.branch("main").open().perform(&env).await?;

        env.reset();
        let employees = query_employees(&branch, &env).await?;
        assert!(
            employees.contains(&"id:alice".parse()?),
            "committed rule must resolve"
        );
        assert_eq!(env.count("Preload"), 0, "a local query forwards no hints");
        let queue = Provider::<Speculation>::execute(&env, ()).await;
        assert_eq!(queue.pending(), 0, "nothing was queued");
        Ok(())
    }

    /// A department's highest salary: a concept whose field reads the
    /// relation the salary rules derive, `org/dept-salary`, and picks
    /// its greatest claim.
    fn dept_top() -> anyhow::Result<ConceptDescriptor> {
        Ok(serde_json::from_value(serde_json::json!({ "with": {
            "top": { "the": "org/dept-salary", "as": "natural:", "pick": "max" }
        }}))?)
    }

    /// A committed rule derives a relation a ranked field reads: the
    /// rule stores, discovers and hydrates through the `db.rule/*`
    /// rail, and a field picking `max` over its relation chooses among
    /// the candidates it derives over committed facts.
    #[dialog_common::test]
    async fn it_elects_over_a_relation_a_committed_rule_derives() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        // dept-salary(dept, salary) :- dept(employee, dept), salary(employee, salary)
        let rule = {
            let json = serde_json::json!({
                "deduce": { "with": {
                    "salary": { "the": "org/dept-salary", "as": "natural:", "cardinality": "many" }
                }},
                "when": [{
                    "assert": { "with": {
                        "dept": { "the": "org/dept", "as": "entity:" },
                        "salary": { "the": "org/salary", "as": "natural:" }
                    }},
                    "where": {
                        "this": { "?": { "name": "employee" } },
                        "dept": { "?": { "name": "this" } },
                        "salary": { "?": { "name": "salary" } }
                    }
                }]
            });
            let descriptor: DeductiveRuleDescriptor =
                serde_json::from_value(json).expect("descriptor parses");
            descriptor.compile().expect("rule compiles")
        };
        let dept_top = dept_top()?;

        let dept: Entity = "id:dept-a".parse()?;
        let alice: Entity = "id:alice".parse()?;
        let bob: Entity = "id:bob".parse()?;
        branch
            .transaction()
            .assert(the!("org/dept").of(alice.clone()).is(dept.clone()))
            .assert(the!("org/salary").of(alice.clone()).is(3u32))
            .assert(the!("org/dept").of(bob.clone()).is(dept.clone()))
            .assert(the!("org/salary").of(bob.clone()).is(4u32))
            .assert(&rule)
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let mut terms = Parameters::new();
        terms.insert("this".into(), Term::var("dept"));
        terms.insert("top".into(), Term::var("top"));
        let rows: Vec<ConceptConclusion> = branch
            .query()
            .select(ConceptQuery {
                predicate: dept_top,
                terms,
            })
            .perform(&operator)
            .try_vec()
            .await?;
        assert_eq!(rows.len(), 1, "one elected row for the department");
        assert_eq!(*rows[0].entity(), dept);
        assert_eq!(
            rows[0].get::<u64>("top")?,
            4,
            "the query chose among what the hydrated rule derives"
        );
        Ok(())
    }

    /// A ranked field reads every rule's candidates: the committed rule is found
    /// first and the query's overlay rule after it, and a rule folding
    /// their relation with `max` chooses among what both derive per
    /// entity, never taking either rule alone for the whole answer.
    #[dialog_common::test]
    async fn it_elects_over_a_committed_and_an_overlay_rule_together() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let salary = serde_json::json!({ "with": {
            "salary": { "the": "org/dept-salary", "as": "natural:", "cardinality": "many" }
        }});
        let committed: DeductiveRuleDescriptor = serde_json::from_value(serde_json::json!({
            "deduce": salary,
            "when": [{
                "assert": { "with": {
                    "dept": { "the": "org/dept", "as": "entity:" },
                    "salary": { "the": "org/salary", "as": "natural:" }
                }},
                "where": {
                    "this": { "?": { "name": "employee" } },
                    "dept": { "?": { "name": "this" } },
                    "salary": { "?": { "name": "salary" } }
                }
            }]
        }))?;
        let committed = committed.compile()?;
        let overlay: DeductiveRuleDescriptor = serde_json::from_value(serde_json::json!({
            "deduce": salary,
            "when": [{
                "assert": { "with": {
                    "flat": { "the": "org/flat-total", "as": "natural:" }
                }},
                "where": {
                    "this": { "?": { "name": "this" } },
                    "flat": { "?": { "name": "salary" } }
                }
            }]
        }))?;
        let overlay = overlay.compile()?;
        let dept_top = dept_top()?;

        let dept_a: Entity = "id:dept-a".parse()?;
        let dept_b: Entity = "id:dept-b".parse()?;
        let alice: Entity = "id:alice".parse()?;
        let bob: Entity = "id:bob".parse()?;
        branch
            .transaction()
            .assert(the!("org/dept").of(alice.clone()).is(dept_a.clone()))
            .assert(the!("org/salary").of(alice.clone()).is(3u32))
            .assert(the!("org/dept").of(bob.clone()).is(dept_a.clone()))
            .assert(the!("org/salary").of(bob.clone()).is(4u32))
            .assert(the!("org/flat-total").of(dept_b.clone()).is(9u32))
            .assert(&committed)
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let mut terms = Parameters::new();
        terms.insert("this".into(), Term::var("dept"));
        terms.insert("top".into(), Term::var("top"));
        let rows: Vec<ConceptConclusion> = branch
            .query()
            .with(&overlay)
            .select(ConceptQuery {
                predicate: dept_top,
                terms,
            })
            .perform(&operator)
            .try_vec()
            .await?;
        let mut tops: Vec<(Entity, u64)> = rows
            .iter()
            .map(|row| Ok((row.entity().clone(), row.get::<u64>("top")?)))
            .collect::<anyhow::Result<_>>()?;
        tops.sort();
        assert_eq!(
            tops,
            vec![(dept_a, 4), (dept_b, 9)],
            "the committed and the overlay rule both contribute"
        );
        Ok(())
    }

    // ----- (7) no rules => implicit-only, empty -----------------------

    #[dialog_common::test]
    async fn it_returns_empty_when_no_rules() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let alice: Entity = "id:alice".parse()?;
        branch
            .transaction()
            .assert(the!("org/person-name").of(alice).is("Alice".to_string()))
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        let branch = repo.branch("main").open().perform(&operator).await?;

        // No rule stored, no `employee` fact: nothing matches.
        assert!(query_employees(&branch, &operator).await?.is_empty());
        Ok(())
    }

    // ----- (2) overlay rule resolves via the transient layer ----------

    #[dialog_common::test]
    async fn it_resolves_an_overlay_rule() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let alice: Entity = "id:alice".parse()?;
        branch
            .transaction()
            .assert(
                the!("org/person-name")
                    .of(alice.clone())
                    .is("Alice".to_string()),
            )
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        let branch = repo.branch("main").open().perform(&operator).await?;

        // Rule lives only in the overlay (uncommitted) — must still resolve.
        let mut terms = Parameters::new();
        terms.insert("this".into(), Term::var("this"));
        terms.insert("name".into(), Term::var("name"));
        let rows: Vec<ConceptConclusion> = branch
            .query()
            .with(employee_from_person())
            .select(ConceptQuery {
                predicate: employee_descriptor(),
                terms,
            })
            .perform(&operator)
            .try_vec()
            .await?;
        assert!(rows.iter().any(|c| *c.entity() == alice));
        Ok(())
    }

    // ----- (3) overlay rule resolves AFTER a prior query (head fixed) --
    // The regression for the bug we hit: a prior query of the concept
    // populates the discovery cache (empty) at the current head; an
    // overlay rule must NOT be masked by that cache (head hasn't moved).

    #[dialog_common::test]
    async fn it_resolves_overlay_rule_after_prior_query() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let alice: Entity = "id:alice".parse()?;
        branch
            .transaction()
            .assert(
                the!("org/person-name")
                    .of(alice.clone())
                    .is("Alice".to_string()),
            )
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        let branch = repo.branch("main").open().perform(&operator).await?;

        // Prime the durable discovery cache with an empty result.
        assert!(query_employees(&branch, &operator).await?.is_empty());

        // Now add the rule via the overlay (head unchanged) — must resolve.
        let mut terms = Parameters::new();
        terms.insert("this".into(), Term::var("this"));
        terms.insert("name".into(), Term::var("name"));
        let rows: Vec<ConceptConclusion> = branch
            .query()
            .with(employee_from_person())
            .select(ConceptQuery {
                predicate: employee_descriptor(),
                terms,
            })
            .perform(&operator)
            .try_vec()
            .await?;
        assert!(
            rows.iter().any(|c| *c.entity() == alice),
            "overlay rule must resolve despite a prior cached query at the same head"
        );
        Ok(())
    }

    // ----- (9) overlay rule does NOT leak into a later plain query ----

    #[dialog_common::test]
    async fn it_does_not_leak_overlay_rule_into_later_query() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let alice: Entity = "id:alice".parse()?;
        branch
            .transaction()
            .assert(
                the!("org/person-name")
                    .of(alice.clone())
                    .is("Alice".to_string()),
            )
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        let branch = repo.branch("main").open().perform(&operator).await?;

        // Query WITH the overlay rule — resolves.
        let mut terms = Parameters::new();
        terms.insert("this".into(), Term::var("this"));
        terms.insert("name".into(), Term::var("name"));
        let with_overlay: Vec<ConceptConclusion> = branch
            .query()
            .with(employee_from_person())
            .select(ConceptQuery {
                predicate: employee_descriptor(),
                terms,
            })
            .perform(&operator)
            .try_vec()
            .await?;
        assert!(with_overlay.iter().any(|c| *c.entity() == alice));

        // A subsequent PLAIN query (no overlay) must NOT see it — the
        // transient layer is per-query; nothing was committed.
        assert!(
            query_employees(&branch, &operator).await?.is_empty(),
            "overlay rule must not persist into a later plain query"
        );
        Ok(())
    }

    /// A query carrying a rule of its own is served the rule set an
    /// earlier query with the same rule assembled, as a query over
    /// committed rules is: what the query holds is named by its
    /// revision, so nothing has to be read fresh.
    #[dialog_common::test]
    async fn it_reuses_the_rule_set_of_a_query_with_the_same_rule() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let alice: Entity = "id:alice".parse()?;
        branch
            .transaction()
            .assert(
                the!("org/person-name")
                    .of(alice.clone())
                    .is("Alice".to_string()),
            )
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let employees = || async {
            let mut terms = Parameters::new();
            terms.insert("this".into(), Term::var("this"));
            terms.insert("name".into(), Term::var("name"));
            branch
                .query()
                .with(employee_from_person())
                .select(ConceptQuery {
                    predicate: employee_descriptor(),
                    terms,
                })
                .perform(&operator)
                .try_vec()
                .await
        };

        let first: Vec<ConceptConclusion> = employees().await?;
        assert!(first.iter().any(|c| *c.entity() == alice));
        let reused = branch.rule_cache().reused();

        let second: Vec<ConceptConclusion> = employees().await?;
        assert!(second.iter().any(|c| *c.entity() == alice));
        assert!(
            branch.rule_cache().reused() > reused,
            "the second query must be served the rule set the first assembled"
        );
        Ok(())
    }

    /// `org/employee-peer`: the name of every employee, of each
    /// employee, read from the derived `org/employee-name` once for each
    /// of the two.
    fn peers_of_employees() -> DeductiveRule {
        let employee = |this: &str, name: &str| {
            serde_json::json!({
                "assert": { "with": { "name": { "the": "org/employee-name", "as": "text:" } } },
                "where": {
                    "this": { "?": { "name": this } },
                    "name": { "?": { "name": name } }
                }
            })
        };
        let json = serde_json::json!({
            "deduce": { "with": { "peer": {
                "the": "org/employee-peer", "as": "text:", "cardinality": "many"
            } } },
            "when": [employee("this", "name"), employee("other", "peer")]
        });
        let d: DeductiveRuleDescriptor = serde_json::from_value(json).expect("descriptor parses");
        d.compile().expect("rule compiles")
    }

    /// A read of memory alone has no branch to keep rule sets in, and
    /// keeps the ones it assembles for as long as the query runs: a
    /// concept read twice in one query is assembled once.
    #[dialog_common::test]
    async fn it_assembles_a_rule_set_once_for_a_read_with_no_line() -> anyhow::Result<()> {
        let (operator, _profile) = test_session_with_peer().await;
        let memory = Ephemeral::new();
        for (who, name) in [("id:alice", "Alice"), ("id:bob", "Bob")] {
            memory.assert(
                the!("org/person-name")
                    .of(who.parse::<Entity>()?)
                    .is(name.to_string()),
            )?;
        }

        // The employees alone: the one concept's rule set.
        let mut terms = Parameters::new();
        terms.insert("this".into(), Term::var("this"));
        terms.insert("name".into(), Term::var("name"));
        assembled_alone::take();
        let employees: Vec<ConceptConclusion> = QueryLayer::from(&memory)
            .with(employee_from_person())
            .select(ConceptQuery {
                predicate: employee_descriptor(),
                terms,
            })
            .perform(&operator)
            .try_vec()
            .await?;
        assert_eq!(employees.len(), 2);
        let alone = assembled_alone::take();
        assert!(alone >= 1, "the read assembles the concept's rule set");

        // The peers read the employees twice: their own rule set more,
        // and the employees' still once.
        let peers = peers_of_employees();
        let mut terms = Parameters::new();
        terms.insert("this".into(), Term::var("this"));
        terms.insert("peer".into(), Term::var("peer"));
        let rows: Vec<ConceptConclusion> = QueryLayer::from(&memory)
            .with(employee_from_person())
            .with(peers.clone())
            .select(ConceptQuery {
                predicate: peers.conclusion().clone(),
                terms,
            })
            .perform(&operator)
            .try_vec()
            .await?;
        assert!(!rows.is_empty(), "the employees have peers");
        assert_eq!(
            assembled_alone::take(),
            alone + 1,
            "the second read of the employees assembles nothing"
        );
        Ok(())
    }

    /// A read of memory alone that keeps its rule sets
    /// ([`QueryLayer::keeping`]) assembles them once for every query
    /// laying the same rules: the next query assembles none, and reads
    /// the facts as they are then. A query laying other rules over the
    /// same memory is not served them, and one that keeps nothing
    /// assembles its own, so each answers as it would with nothing kept.
    #[dialog_common::test]
    async fn it_keeps_the_rule_sets_of_a_read_with_no_line_between_queries() -> anyhow::Result<()> {
        let (operator, _profile) = test_session_with_peer().await;
        let memory = Ephemeral::new();
        let person = |who: &str, name: &str| -> anyhow::Result<()> {
            memory.assert(
                the!("org/person-name")
                    .of(who.parse::<Entity>()?)
                    .is(name.to_string()),
            )?;
            Ok(())
        };
        person("id:alice", "Alice")?;
        person("id:bob", "Bob")?;
        let employees = || {
            let mut terms = Parameters::new();
            terms.insert("this".into(), Term::var("this"));
            terms.insert("name".into(), Term::var("name"));
            ConceptQuery {
                predicate: employee_descriptor(),
                terms,
            }
        };
        let names = |rows: Vec<ConceptConclusion>| {
            let mut names: Vec<String> = rows.iter().map(|row| row.entity().to_string()).collect();
            names.sort();
            names
        };
        let kept = KeptRules::new();

        assembled_alone::take();
        judged::take();
        let first: Vec<ConceptConclusion> = QueryLayer::from(&memory)
            .with(employee_from_person())
            .keeping(&kept)
            .select(employees())
            .perform(&operator)
            .try_vec()
            .await?;
        assert_eq!(names(first), ["id:alice", "id:bob"]);
        assert!(assembled_alone::take() >= 1, "the first read assembles");
        assert_eq!(judged::take(), 1, "and judges the rule once");

        // The same rules over the same memory, a fact more in it: no
        // rule set is assembled, and the fact is read.
        person("id:carol", "Carol")?;
        let second: Vec<ConceptConclusion> = QueryLayer::from(&memory)
            .with(employee_from_person())
            .keeping(&kept)
            .select(employees())
            .perform(&operator)
            .try_vec()
            .await?;
        assert_eq!(names(second), ["id:alice", "id:bob", "id:carol"]);
        assert_eq!(
            assembled_alone::take(),
            0,
            "the second read is served the rule set the first kept"
        );
        assert_eq!(judged::take(), 0, "and what its rule was judged to be");

        // No rule laid over the read: the rule set kept for the rule is
        // not this read's, and no person is an employee.
        let unruled: Vec<ConceptConclusion> = QueryLayer::from(&memory)
            .keeping(&kept)
            .select(employees())
            .perform(&operator)
            .try_vec()
            .await?;
        assert!(unruled.is_empty(), "{:?}", names(unruled));
        assert!(assembled_alone::take() >= 1, "other rules, another set");

        // And the rule again is still served what was kept for it.
        let third: Vec<ConceptConclusion> = QueryLayer::from(&memory)
            .with(employee_from_person())
            .keeping(&kept)
            .select(employees())
            .perform(&operator)
            .try_vec()
            .await?;
        assert_eq!(names(third), ["id:alice", "id:bob", "id:carol"]);

        // Beside what is kept, a rule set is assembled and no body is
        // judged again.
        assembled_alone::take();
        judged::take();
        let beside: Vec<ConceptConclusion> = QueryLayer::from(&memory)
            .with(employee_from_person())
            .keeping(&kept.beside())
            .select(employees())
            .perform(&operator)
            .try_vec()
            .await?;
        assert_eq!(names(beside), ["id:alice", "id:bob", "id:carol"]);
        assert!(assembled_alone::take() >= 1, "beside it, another set");
        assert_eq!(judged::take(), 0, "of the same bodies");

        // A read that keeps nothing assembles its own, and answers the
        // same.
        assembled_alone::take();
        let alone: Vec<ConceptConclusion> = QueryLayer::from(&memory)
            .with(employee_from_person())
            .select(employees())
            .perform(&operator)
            .try_vec()
            .await?;
        assert_eq!(names(alone), ["id:alice", "id:bob", "id:carol"]);
        assert!(
            assembled_alone::take() >= 1,
            "nothing kept, assembled again"
        );
        Ok(())
    }

    /// A branch holding `alice` as a person and the committed rule
    /// deriving employees from persons.
    async fn branch_with_employee_rule(
        operator: &Peer<VolatileSpace, Session>,
        repo: &Repository<Credential>,
    ) -> anyhow::Result<(Branch, Entity)> {
        let alice: Entity = "id:alice".parse()?;
        repo.branch("main")
            .open()
            .perform(operator)
            .await?
            .transaction()
            .assert(
                the!("org/person-name")
                    .of(alice.clone())
                    .is("Alice".to_string()),
            )
            .assert(employee_from_person())
            .commit()
            .publish()
            .perform(operator)
            .await?;
        Ok((repo.branch("main").open().perform(operator).await?, alice))
    }

    /// A session-overlay write that installs no rule leaves every rule
    /// set standing: the next query is served the set the last one
    /// assembled instead of rebuilding it.
    #[dialog_common::test]
    async fn it_reuses_the_rule_set_across_an_overlay_write_without_rules() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let (branch, alice) = branch_with_employee_rule(&operator, &repo).await?;

        assert!(query_employees(&branch, &operator).await?.contains(&alice));
        let reused = branch.rule_cache().reused();

        branch.overlay().assert(
            the!("org/person-role")
                .of(alice.clone())
                .is("Engineer".to_string()),
        )?;
        assert!(query_employees(&branch, &operator).await?.contains(&alice));
        assert!(
            branch.rule_cache().reused() > reused,
            "an overlay write without a rule must not rebuild the rule set"
        );
        Ok(())
    }

    /// A commit that installs no rule leaves every rule set standing,
    /// though it moves the head and the tree root.
    #[dialog_common::test]
    async fn it_reuses_the_rule_set_across_a_commit_without_rules() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let (branch, alice) = branch_with_employee_rule(&operator, &repo).await?;

        assert!(query_employees(&branch, &operator).await?.contains(&alice));
        let reused = branch.rule_cache().reused();

        let bob: Entity = "id:bob".parse()?;
        branch
            .transaction()
            .assert(
                the!("org/person-name")
                    .of(bob.clone())
                    .is("Bob".to_string()),
            )
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        let employees = query_employees(&branch, &operator).await?;
        assert!(employees.contains(&alice) && employees.contains(&bob));
        assert!(
            branch.rule_cache().reused() > reused,
            "a commit without a rule must not rebuild the rule set"
        );
        Ok(())
    }

    /// A rule that arrived is compiled by the first commit or read that needs
    /// it and then kept while it stands: the commits after it that write what
    /// it reads, and the reads between them, compile none. So is one a session
    /// lays over its reads without storing it.
    #[dialog_common::test]
    async fn it_compiles_a_rule_once_for_the_commits_and_reads_after() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let mut changes = Changes::new();
        employee_from_person().assert(&mut changes);
        arrive(&branch, &operator, changes).await?;
        let branch = repo.branch("main").open().perform(&operator).await?;

        judged::take();
        let mut assembled = None;
        for (count, name) in ["alice", "bob", "carol"].into_iter().enumerate() {
            let person: Entity = format!("id:{name}").parse()?;
            branch
                .transaction()
                .assert(the!("org/person-name").of(person).is(name.to_string()))
                .commit()
                .publish()
                .perform(&operator)
                .await?;
            for _ in 0..2 {
                let employees = query_employees(&branch, &operator).await?;
                assert_eq!(employees.len(), count + 1);
            }
            let now = branch.rule_cache().assembled();
            assert_eq!(*assembled.get_or_insert(now), now, "after {name}");
        }
        assert_eq!(judged::take(), 1, "one rule, compiled once");

        // A rule no commit stores, over the same branch.
        let own = rule_with_person_attr("org/person-nickname");
        for _ in 0..3 {
            let mut terms = Parameters::new();
            terms.insert("this".into(), Term::var("this"));
            terms.insert("name".into(), Term::var("name"));
            let rows: Vec<ConceptConclusion> = branch
                .query()
                .with(own.clone())
                .select(ConceptQuery {
                    predicate: employee_descriptor(),
                    terms,
                })
                .perform(&operator)
                .try_vec()
                .await?;
            assert_eq!(rows.len(), 3);
        }
        assert_eq!(judged::take(), 1, "the session's rule, compiled once");
        Ok(())
    }

    /// A commit that installs a rule after commits that installed none
    /// moves the rules root they carried: the next query sees the new
    /// rule, though the rule set before it was served across those
    /// commits.
    #[dialog_common::test]
    async fn it_sees_a_rule_committed_after_commits_without_rules() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let (branch, alice) = branch_with_employee_rule(&operator, &repo).await?;
        assert_eq!(
            query_employees(&branch, &operator).await?,
            vec![alice.clone()]
        );

        let carol: Entity = "id:carol".parse()?;
        branch
            .transaction()
            .assert(
                the!("org/contractor-name")
                    .of(carol.clone())
                    .is("Carol".to_string()),
            )
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        let reused = branch.rule_cache().reused();
        assert_eq!(
            query_employees(&branch, &operator).await?,
            vec![alice.clone()]
        );
        assert!(
            branch.rule_cache().reused() > reused,
            "the commit without a rule carried the rules root"
        );

        branch
            .transaction()
            .assert(rule_with_person_attr("org/contractor-name"))
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        let employees = query_employees(&branch, &operator).await?;
        assert!(
            employees.contains(&alice) && employees.contains(&carol),
            "the committed rule is seen: {employees:?}"
        );
        Ok(())
    }

    /// A rule installed by a commit that does not classify its batch (a
    /// raw commit, as a pull or a merge lands one) is seen, though the
    /// commit before it carried the rules root: the carried root names
    /// the head it was carried to, and any other head is its own rules
    /// root.
    #[dialog_common::test]
    async fn it_sees_a_rule_a_head_move_it_did_not_classify_installed() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let (branch, alice) = branch_with_employee_rule(&operator, &repo).await?;
        let carol: Entity = "id:carol".parse()?;
        branch
            .transaction()
            .assert(
                the!("org/contractor-name")
                    .of(carol.clone())
                    .is("Carol".to_string()),
            )
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        assert_eq!(
            query_employees(&branch, &operator).await?,
            vec![alice.clone()]
        );

        let mut changes = dialog_corpus::Changes::new();
        rule_with_person_attr("org/contractor-name").assert(&mut changes);
        branch
            .commit(stream::iter(changes.into_instructions()))
            // Landed as a replica wrote it: no application writes a rule's
            // storage (R39).
            .machinery()
            .perform(&operator)
            .await?;
        let employees = query_employees(&branch, &operator).await?;
        assert!(
            employees.contains(&alice) && employees.contains(&carol),
            "the rule the raw commit installed is seen: {employees:?}"
        );
        Ok(())
    }

    /// A subscription to a concept whose field is read under a ranked
    /// type, derived by rules, resolves it under two spellings: its own
    /// fields and its relation's attribute concept (field `is`). The two
    /// share an identity; each keeps its own rule set, so the re-poll
    /// after a commit does not evict one with the other.
    #[dialog_common::test]
    async fn it_keeps_a_rule_set_per_spelling_of_a_concept() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let cases = ["case:active", "case:invited"];
        let rule = |case: &str, flag: &str| -> anyhow::Result<DeductiveRule> {
            let descriptor: DeductiveRuleDescriptor = serde_json::from_value(serde_json::json!({
                "deduce": { "with": { "status": { "the": "account/status", "as": cases } } },
                "when": [
                    {
                        "assert": { "with": { "flag": { "the": flag, "as": "text:" } } },
                        "where": { "this": { "?": { "name": "this" } }, "flag": { "?": { "name": "flag" } } }
                    },
                    { "assert": "==", "where": { "this": { "?": { "name": "status" } }, "is": case } }
                ]
            }))?;
            Ok(descriptor.compile()?)
        };
        let account: Entity = "id:account".parse()?;
        repo.branch("main")
            .open()
            .perform(&operator)
            .await?
            .transaction()
            .assert(rule("case:active", "account/active")?)
            .assert(rule("case:invited", "account/invited")?)
            .assert(
                the!("account/invited")
                    .of(account.clone())
                    .is("yes".to_string()),
            )
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let status: ConceptDescriptor = serde_json::from_value(serde_json::json!({
            "with": { "status": { "the": "account/status", "as": cases } }
        }))?;
        let query = || {
            let mut terms = Parameters::new();
            terms.insert("this".into(), Term::var("this"));
            terms.insert("status".into(), Term::var("status"));
            ConceptQuery {
                predicate: status.clone(),
                terms,
            }
        };

        let mut subscription = branch.subscribe(query());
        let first = subscription.poll(&operator).await?;
        assert!(first.is_some_and(|delta| delta.asserted.len() == 1));
        let mut promote = dialog_corpus::Changes::new();
        promote.associate(
            "account/active".parse()?,
            account.clone(),
            Value::String("yes".into()),
            dialog_corpus::Cardinality::One,
        );
        branch
            .transaction()
            .assert(promote)
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        subscription.poll(&operator).await?;
        assert_eq!(
            branch.rule_cache().spellings(&status.this()),
            2,
            "the re-poll resolves both spellings, and each keeps its own set"
        );
        Ok(())
    }

    /// Two repositories opened through one environment share what rule
    /// resolution decodes (a body decoded for one is not decoded again for
    /// the other), but each assembles its own rule set, keyed by its own
    /// lines' rules. The plan cache is shared the same way, through the
    /// same environment-wide handle, but goes unobserved here: a
    /// `PlanCache` offers no way to inspect its entries, and one added
    /// for a test alone would widen `dialog-query`'s API.
    #[dialog_common::test]
    async fn it_shares_decoded_rules_between_repositories_but_not_rule_sets() -> anyhow::Result<()>
    {
        let (operator, profile) = test_session_with_peer().await;
        let ours = test_repo(&operator, &profile).await;
        let theirs = test_repo(&operator, &profile).await;
        let (our_branch, alice) = branch_with_employee_rule(&operator, &ours).await?;
        let (their_branch, _) = branch_with_employee_rule(&operator, &theirs).await?;
        assert_eq!(
            query_employees(&our_branch, &operator).await?,
            vec![alice.clone()]
        );

        let rule = employee_from_person();
        let entity = rule.this();
        assert!(
            their_branch
                .rule_cache()
                .body(&entity, &rule.stored())
                .is_some(),
            "the body our query decoded is theirs to reuse"
        );
        let concept = employee_descriptor().this();
        assert_eq!(their_branch.rule_cache().spellings(&concept), 0);
        assert_eq!(
            query_employees(&their_branch, &operator).await?,
            vec![alice]
        );
        assert_eq!(their_branch.rule_cache().spellings(&concept), 1);
        assert_eq!(our_branch.rule_cache().spellings(&concept), 1);
        Ok(())
    }

    /// A transaction whose writes install no rule reads through the rule
    /// set a query of its branch assembled.
    #[dialog_common::test]
    async fn it_reuses_the_branch_rule_set_in_a_transaction_without_rules() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let (branch, alice) = branch_with_employee_rule(&operator, &repo).await?;

        assert!(query_employees(&branch, &operator).await?.contains(&alice));
        let reused = branch.rule_cache().reused();

        let bob: Entity = "id:bob".parse()?;
        let tx = branch.transaction().assert(
            the!("org/person-name")
                .of(bob.clone())
                .is("Bob".to_string()),
        );
        let employees = transaction_employees(&tx, &operator).await?;
        assert!(employees.contains(&alice) && employees.contains(&bob));
        assert!(
            branch.rule_cache().reused() > reused,
            "a transaction without a rule must not rebuild the rule set"
        );
        Ok(())
    }

    /// A rule arriving in the session overlay for a concept in another
    /// concept's closure is seen by the next query of the other, though
    /// that query's rule set was assembled before the rule arrived.
    #[dialog_common::test]
    async fn it_sees_an_overlay_rule_in_the_closure_of_a_cached_rule_set() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let alice: Entity = "id:alice".parse()?;
        repo.branch("main")
            .open()
            .perform(&operator)
            .await?
            .transaction()
            .assert(
                the!("org/person-name")
                    .of(alice.clone())
                    .is("Alice".to_string()),
            )
            .assert(projection("org/employee-name", "org/staff-name", "name"))
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        let branch = repo.branch("main").open().perform(&operator).await?;

        assert!(staff(&branch, &operator).await?.is_empty());
        branch.overlay().assert(employee_from_person())?;
        assert_eq!(staff(&branch, &operator).await?, vec![alice]);
        Ok(())
    }

    /// A rule a transaction stages is read by the transaction's query,
    /// though a query of its branch assembled the rule set without it.
    #[dialog_common::test]
    async fn it_sees_a_staged_rule_after_a_cached_rule_set() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let alice: Entity = "id:alice".parse()?;
        repo.branch("main")
            .open()
            .perform(&operator)
            .await?
            .transaction()
            .assert(
                the!("org/person-name")
                    .of(alice.clone())
                    .is("Alice".to_string()),
            )
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        let branch = repo.branch("main").open().perform(&operator).await?;

        assert!(query_employees(&branch, &operator).await?.is_empty());
        let tx = branch.transaction().assert(employee_from_person());
        assert_eq!(transaction_employees(&tx, &operator).await?, vec![alice]);
        Ok(())
    }

    /// A rule whose source bytes are forged (another rule's, stored under
    /// its entity) is inert even after the genuine body under that entity
    /// was decoded: the body cache decodes bytes a read found, and never
    /// stands in for them.
    #[dialog_common::test]
    async fn it_keeps_forged_bytes_inert_after_the_genuine_body_is_cached() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let alice: Entity = "id:alice".parse()?;
        repo.branch("main")
            .open()
            .perform(&operator)
            .await?
            .transaction()
            .assert(
                the!("org/person-name")
                    .of(alice.clone())
                    .is("Alice".to_string()),
            )
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let mut genuine = Changes::new();
        employee_from_person().assert(&mut genuine);
        // The bytes of another rule: they decode, but not to a rule stored
        // under this entity.
        let other = Value::Bytes(rule_with_person_attr("org/person-alias").encode());
        let mut forged = Changes::new();
        for (of, the, change) in genuine.iter() {
            let dialog_corpus::Change::Assert(value, cardinality) = change else {
                continue;
            };
            let value = if *the == source_attr() {
                other.clone()
            } else {
                value.clone()
            };
            forged.associate(the.clone(), of.clone(), value, *cardinality);
        }

        let employees = |overlay: Changes| {
            let branch = &branch;
            let operator = &operator;
            async move {
                let mut terms = Parameters::new();
                terms.insert("this".into(), Term::var("this"));
                terms.insert("name".into(), Term::var("name"));
                let rows: Vec<ConceptConclusion> = branch
                    .query()
                    .with(overlay)
                    .select(ConceptQuery {
                        predicate: employee_descriptor(),
                        terms,
                    })
                    .perform(operator)
                    .try_vec()
                    .await?;
                anyhow::Ok(rows.iter().map(|c| c.entity().clone()).collect::<Vec<_>>())
            }
        };

        assert_eq!(employees(genuine).await?, vec![alice]);
        assert!(
            employees(forged).await?.is_empty(),
            "forged bytes under a cached entity must stay inert"
        );
        Ok(())
    }

    // ----- (5) discovery cache invalidated when the head moves --------
    // Query once (caches empty at head H0), then commit a rule (head ->
    // H1); the next query must re-scan and resolve it.

    #[dialog_common::test]
    async fn it_invalidates_discovery_on_head_move() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let alice: Entity = "id:alice".parse()?;
        branch
            .transaction()
            .assert(
                the!("org/person-name")
                    .of(alice.clone())
                    .is("Alice".to_string()),
            )
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        let branch = repo.branch("main").open().perform(&operator).await?;

        // Cache empty at the current head.
        assert!(query_employees(&branch, &operator).await?.is_empty());

        // Commit the rule on the SAME handle → its head advances.
        branch
            .transaction()
            .assert(employee_from_person())
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        // The same handle (head moved) must now re-scan and resolve.
        let employees = query_employees(&branch, &operator).await?;
        assert!(
            employees.contains(&alice),
            "a committed rule must resolve after the head advances (discovery re-scan)"
        );
        Ok(())
    }

    // ----- (6) hydration cache: same rule entity reused, distinct rules
    // distinguished. Two different rule bodies (distinct this()) both
    // resolve; re-querying reuses the cached compiled bodies.

    #[dialog_common::test]
    async fn it_resolves_two_distinct_rules_and_reuses_bodies() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let alice: Entity = "id:alice".parse()?;
        let bob: Entity = "id:bob".parse()?;
        let r1 = rule_with_person_attr("org/person-name");
        let r2 = rule_with_person_attr("org/contractor-name");
        assert_ne!(
            r1.this(),
            r2.this(),
            "distinct bodies ⇒ distinct identities"
        );

        branch
            .transaction()
            .assert(
                the!("org/person-name")
                    .of(alice.clone())
                    .is("Alice".to_string()),
            )
            .assert(
                the!("org/contractor-name")
                    .of(bob.clone())
                    .is("Bob".to_string()),
            )
            .assert(&r1)
            .assert(&r2)
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        let branch = repo.branch("main").open().perform(&operator).await?;

        // Both rules conclude `employee`; Alice (person) and Bob
        // (contractor) both surface.
        let first = query_employees(&branch, &operator).await?;
        assert!(first.contains(&alice) && first.contains(&bob));

        // Second query on the same handle reuses cached bodies (no panic,
        // same result) — exercises the hydration-cache reuse path.
        let second = query_employees(&branch, &operator).await?;
        assert_eq!(first.len(), second.len());
        assert!(second.contains(&alice) && second.contains(&bob));
        Ok(())
    }

    // ----- (8) committed + overlay union: both resolve together -------

    #[dialog_common::test]
    async fn it_unions_committed_and_overlay_rules() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let alice: Entity = "id:alice".parse()?;
        let bob: Entity = "id:bob".parse()?;
        // Commit rule #1 (person) + a person fact + a contractor fact.
        let r1 = rule_with_person_attr("org/person-name");
        branch
            .transaction()
            .assert(
                the!("org/person-name")
                    .of(alice.clone())
                    .is("Alice".to_string()),
            )
            .assert(
                the!("org/contractor-name")
                    .of(bob.clone())
                    .is("Bob".to_string()),
            )
            .assert(&r1)
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        let branch = repo.branch("main").open().perform(&operator).await?;

        // Rule #2 (contractor) only in the overlay.
        let r2 = rule_with_person_attr("org/contractor-name");
        let mut terms = Parameters::new();
        terms.insert("this".into(), Term::var("this"));
        terms.insert("name".into(), Term::var("name"));
        let rows: Vec<ConceptConclusion> = branch
            .query()
            .with(&r2)
            .select(ConceptQuery {
                predicate: employee_descriptor(),
                terms,
            })
            .perform(&operator)
            .try_vec()
            .await?;
        let entities: Vec<Entity> = rows.iter().map(|c| c.entity().clone()).collect();
        assert!(
            entities.contains(&alice),
            "committed rule contributes Alice"
        );
        assert!(entities.contains(&bob), "overlay rule contributes Bob");
        Ok(())
    }

    /// The `employee` query binding every field to a variable.
    fn employees() -> ConceptQuery {
        let mut terms = Parameters::new();
        terms.insert("this".into(), Term::var("this"));
        terms.insert("name".into(), Term::var("name"));
        ConceptQuery {
            predicate: employee_descriptor(),
            terms,
        }
    }

    /// A rule asserted into the branch's session overlay resolves like
    /// a committed one: session-held rules are a rule source of their
    /// own, read fresh every query and never head-cached.
    #[dialog_common::test]
    async fn it_resolves_a_rule_held_in_the_session_overlay() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let bob: Entity = "id:bob".parse()?;
        branch
            .transaction()
            .assert(
                the!("org/contractor-name")
                    .of(bob.clone())
                    .is("Bob".to_string()),
            )
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let before: Vec<ConceptConclusion> = branch
            .select(employees())
            .perform(&operator)
            .try_vec()
            .await?;
        assert!(before.is_empty(), "no rule, no employees");

        branch
            .overlay()
            .assert(rule_with_person_attr("org/contractor-name"))?;
        let after: Vec<ConceptConclusion> = branch
            .select(employees())
            .perform(&operator)
            .try_vec()
            .await?;
        assert_eq!(
            after.iter().map(|c| c.entity().clone()).collect::<Vec<_>>(),
            vec![bob],
            "the session rule concludes Bob"
        );

        branch.overlay().clear();
        let cleared: Vec<ConceptConclusion> = branch
            .select(employees())
            .perform(&operator)
            .try_vec()
            .await?;
        assert!(
            cleared.is_empty(),
            "dropping the session rule drops its conclusions"
        );
        Ok(())
    }

    /// A session rule arriving after a subscription evaluated must
    /// reach it: session rule reads are recorded as rule demand, so
    /// the rule's instant lands in the cover and the poll re-evaluates.
    /// Without that record the instant falls outside the cover and the
    /// poll wrongly reports nothing changed.
    #[dialog_common::test]
    async fn it_propagates_a_session_rule_to_a_subscription() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let bob: Entity = "id:bob".parse()?;
        branch
            .transaction()
            .assert(
                the!("org/contractor-name")
                    .of(bob.clone())
                    .is("Bob".to_string()),
            )
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let mut subscription = branch.subscribe(employees());
        let initial = subscription.poll(&operator).await?.expect("initial");
        assert!(initial.asserted.is_empty(), "no rule, no employees");

        branch
            .overlay()
            .assert(rule_with_person_attr("org/contractor-name"))?;
        let delta = subscription
            .poll(&operator)
            .await?
            .expect("the session rule reaches the subscription");
        assert_eq!(
            delta
                .asserted
                .iter()
                .map(|c| c.entity().clone())
                .collect::<Vec<_>>(),
            vec![bob]
        );

        branch.overlay().clear();
        let delta = subscription
            .poll(&operator)
            .await?
            .expect("dropping the session rule reaches the subscription");
        assert!(delta.asserted.is_empty());
        assert_eq!(delta.retracted.len(), 1);
        Ok(())
    }

    /// A subscription over a rule-derived concept stays quiet when the
    /// overlay changes facts it never reads: the session stamp lands
    /// outside both its fact cover and its rule-discovery cover, so the
    /// poll neither recomputes nor maintains.
    #[dialog_common::test]
    async fn it_ignores_unrelated_overlay_writes_under_a_rule_backed_subscription()
    -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        branch
            .transaction()
            .assert(employee_from_person())
            .assert(
                the!("org/person-name")
                    .of(Entity::new()?)
                    .is("Alice".to_string()),
            )
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let mut subscription = branch.subscribe(employees());
        let initial = subscription.poll(&operator).await?.expect("initial");
        assert_eq!(
            initial.asserted.len(),
            1,
            "the committed rule derives Alice"
        );

        for path in ["/", "/hub", "/space"] {
            let site = Entity::new()?;
            branch
                .overlay()
                .assert(the!("xyz.tonk.site/path").of(site).is(path.to_string()))?;
            assert!(
                subscription.poll(&operator).await?.is_none(),
                "an unrelated session stamp changes nothing"
            );
        }
        assert_eq!(subscription.recomputes(), 1);
        assert_eq!(subscription.maintenances(), 0);
        Ok(())
    }

    // ----- (4) discovery cache keys on head: a stale handle (head not
    // advanced) keeps using its cached discovery and does NOT pick up a
    // rule committed via another handle until it refreshes. This proves
    // the cache actually gates on head (not re-scanning every query).

    #[dialog_common::test]
    async fn it_keeps_discovery_cached_until_head_advances() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;

        let alice: Entity = "id:alice".parse()?;
        repo.branch("main")
            .open()
            .perform(&operator)
            .await?
            .transaction()
            .assert(
                the!("org/person-name")
                    .of(alice.clone())
                    .is("Alice".to_string()),
            )
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        // Handle A: query once → caches empty discovery at head H0.
        let handle_a = repo.branch("main").open().perform(&operator).await?;
        assert!(query_employees(&handle_a, &operator).await?.is_empty());

        // Handle B (independent handle) commits the rule → branch head -> H1.
        repo.branch("main")
            .open()
            .perform(&operator)
            .await?
            .transaction()
            .assert(employee_from_person())
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        // Handle A's head is still H0 (it didn't do the commit), so its
        // cached empty discovery stands — it does NOT see the new rule.
        assert!(
            query_employees(&handle_a, &operator).await?.is_empty(),
            "a handle at the old head must keep its cached discovery"
        );

        // A fresh handle (at H1) does see it — confirms the rule really is
        // committed, and the staleness above is the cache, not missing data.
        let handle_c = repo.branch("main").open().perform(&operator).await?;
        assert!(
            query_employees(&handle_c, &operator)
                .await?
                .contains(&alice)
        );
        Ok(())
    }

    // ----- (11) multi-branch: durable rules from each joined branch ----

    #[dialog_common::test]
    async fn it_unions_rules_across_joined_branches() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;

        // `main` holds a person + the person rule.
        let alice: Entity = "id:alice".parse()?;
        let r_person = rule_with_person_attr("org/person-name");
        repo.branch("main")
            .open()
            .perform(&operator)
            .await?
            .transaction()
            .assert(
                the!("org/person-name")
                    .of(alice.clone())
                    .is("Alice".to_string()),
            )
            .assert(&r_person)
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        // A second branch holds a contractor + the contractor rule.
        let bob: Entity = "id:bob".parse()?;
        let r_contractor = rule_with_person_attr("org/contractor-name");
        repo.branch("other")
            .open()
            .perform(&operator)
            .await?
            .transaction()
            .assert(
                the!("org/contractor-name")
                    .of(bob.clone())
                    .is("Bob".to_string()),
            )
            .assert(&r_contractor)
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let main = repo.branch("main").open().perform(&operator).await?;
        let other = repo.branch("other").open().perform(&operator).await?;

        // Query across both branches — each is a durable layer, so both
        // rules (and both their input facts) participate.
        let mut terms = Parameters::new();
        terms.insert("this".into(), Term::var("this"));
        terms.insert("name".into(), Term::var("name"));
        let rows: Vec<ConceptConclusion> = main
            .query()
            .join(&other)
            .select(ConceptQuery {
                predicate: employee_descriptor(),
                terms,
            })
            .perform(&operator)
            .try_vec()
            .await?;
        let entities: Vec<Entity> = rows.iter().map(|c| c.entity().clone()).collect();
        assert!(entities.contains(&alice), "main's rule contributes Alice");
        assert!(entities.contains(&bob), "other's rule contributes Bob");
        Ok(())
    }

    // ===== cache INVALIDATION ========================================

    // A committed rule that is later RETRACTED must stop resolving: the
    // retract moves the head, so the discovery cache re-scans and finds
    // the rule's `dialog.rule/*` facts gone. The inverse of the
    // head-move-adds case.

    #[dialog_common::test]
    async fn it_invalidates_discovery_when_a_rule_is_retracted() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let alice: Entity = "id:alice".parse()?;
        let rule = employee_from_person();
        branch
            .transaction()
            .assert(
                the!("org/person-name")
                    .of(alice.clone())
                    .is("Alice".to_string()),
            )
            .assert(&rule)
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        // Resolves while committed (also primes the cache at this head).
        assert!(query_employees(&branch, &operator).await?.contains(&alice));

        // Retract the rule's facts on the same handle → head advances.
        branch
            .transaction()
            .retract(&rule)
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        // Re-scan at the new head finds no rule → no rows.
        assert!(
            query_employees(&branch, &operator).await?.is_empty(),
            "a retracted rule must stop resolving (discovery re-scan at new head)"
        );
        Ok(())
    }

    // Changing a rule's BODY produces a new content-addressed rule
    // entity; the hydration cache (keyed by that entity) must not serve
    // the old compiled body for the new entity. Here two distinct
    // bodies share the SAME conclusion concept: both must resolve their
    // own input attribute, proving no cross-contamination.

    #[dialog_common::test]
    async fn it_does_not_reuse_a_body_across_distinct_rule_entities() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        // v1 reads org/person-name; commit it + a matching person fact.
        let alice: Entity = "id:alice".parse()?;
        let v1 = rule_with_person_attr("org/person-name");
        branch
            .transaction()
            .assert(
                the!("org/person-name")
                    .of(alice.clone())
                    .is("Alice".to_string()),
            )
            .assert(&v1)
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        let branch = repo.branch("main").open().perform(&operator).await?;
        // Prime the hydration cache for v1.
        assert!(query_employees(&branch, &operator).await?.contains(&alice));

        // v2 reads org/agent-name (a DIFFERENT body ⇒ different this()).
        // Commit it + a matching agent fact. v2 must resolve via its OWN
        // body, not v1's cached one.
        let carol: Entity = "id:carol".parse()?;
        let v2 = rule_with_person_attr("org/agent-name");
        assert_ne!(v1.this(), v2.this());
        branch
            .transaction()
            .assert(
                the!("org/agent-name")
                    .of(carol.clone())
                    .is("Carol".to_string()),
            )
            .assert(&v2)
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        // Both resolve, each via its own (correctly distinct) compiled body.
        let employees = query_employees(&branch, &operator).await?;
        assert!(
            employees.contains(&alice),
            "v1 still resolves its person input"
        );
        assert!(
            employees.contains(&carol),
            "v2 resolves its agent input via its own body, not v1's cached one"
        );
        Ok(())
    }

    /// Tonk's `space/presence` shape: a concept whose optional field
    /// reads a relation derived by rules whose bodies read the concept
    /// itself for a required field. Two rules offer cases, every space
    /// with a subject `case:remote` and the one whose subject has a
    /// replica `case:replicated`, and the field elects among them with
    /// `top`, the first listed best: the better-ranked case wins, and
    /// no rule negates anything.
    #[dialog_common::test]
    async fn it_derives_an_optional_field_from_a_rule_reading_the_concept() -> anyhow::Result<()> {
        use dialog_query::rule::deductive::descriptor::DeductiveRuleDescriptor;

        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let cases = serde_json::json!(["case:replicated", "case:remote"]);
        let space = serde_json::json!({ "with": {
            "subject": { "the": "load.space/subject", "as": "entity:" },
            "presence": {
                "the": "load.space/case",
                "as": cases,
                "cardinality": "many",
                "optional": true,
                "pick": "top"
            }
        } });
        let replica = serde_json::json!({ "with": {
            "subject": { "the": "load.replica/subject", "as": "entity:" },
            "profile": { "the": "load.replica/profile", "as": "entity:" }
        } });
        let case = serde_json::json!({ "with": {
            "case": { "the": "load.space/case", "as": "entity:", "cardinality": "many" }
        } });
        let remote: DeductiveRuleDescriptor = serde_json::from_value(serde_json::json!({
            "deduce": case,
            "when": [
                { "assert": space, "where": {
                    "this": { "?": { "name": "this" } },
                    "subject": { "?": { "name": "subject" } } } },
                { "assert": "==", "where": {
                    "this": { "?": { "name": "case" } },
                    "is": "case:remote" } }
            ]
        }))?;
        let remote = remote.compile()?;
        let replicated: DeductiveRuleDescriptor = serde_json::from_value(serde_json::json!({
            "deduce": case,
            "when": [
                { "assert": space, "where": {
                    "this": { "?": { "name": "this" } },
                    "subject": { "?": { "name": "subject" } } } },
                { "assert": replica, "where": {
                    "subject": { "?": { "name": "subject" } } } },
                { "assert": "==", "where": {
                    "this": { "?": { "name": "case" } },
                    "is": "case:replicated" } }
            ]
        }))?;
        let replicated = replicated.compile()?;
        let here: Entity = "id:space-here".parse()?;
        let away: Entity = "id:space-away".parse()?;
        let device: Entity = "id:device".parse()?;
        branch
            .transaction()
            .assert(&remote)
            .assert(&replicated)
            .assert(
                the!("load.space/subject")
                    .of(here.clone())
                    .is("id:subject-here".parse::<Entity>()?),
            )
            .assert(
                the!("load.space/subject")
                    .of(away.clone())
                    .is("id:subject-away".parse::<Entity>()?),
            )
            .assert(
                the!("load.replica/subject")
                    .of("id:replica".parse::<Entity>()?)
                    .is("id:subject-here".parse::<Entity>()?),
            )
            .assert(
                the!("load.replica/profile")
                    .of("id:replica".parse::<Entity>()?)
                    .is(device),
            )
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        // Read through the concept itself: each space carries the
        // best-ranked case a rule derives for it.
        let predicate: ConceptDescriptor = serde_json::from_value(space.clone())?;
        let mut terms = Parameters::new();
        terms.insert("this".into(), Term::var("this"));
        terms.insert("subject".into(), Term::var("subject"));
        terms.insert("presence".into(), Term::var("presence"));
        let mut rows: Vec<(Entity, Option<String>)> = branch
            .select(ConceptQuery { predicate, terms })
            .perform(&operator)
            .try_vec()
            .await?
            .into_iter()
            .map(|row| {
                let presence = row
                    .get::<Entity>("presence")
                    .ok()
                    .map(|value| value.to_string());
                (row.entity().clone(), presence)
            })
            .collect();
        rows.sort();
        assert_eq!(
            rows,
            vec![
                (away, Some("case:remote".to_string())),
                (here, Some("case:replicated".to_string())),
            ]
        );
        Ok(())
    }
}

#[cfg(test)]
mod resolver_tests {
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use crate::helpers::{Counting, test_repo};
    use crate::{Branch, Repository};
    use dialog_common::Blake3Hash;
    use dialog_corpus::{Entity, Value};
    use dialog_peer::Peer;
    use dialog_peer::helpers::test_session_with_peer;
    use dialog_query::concept::query::ConceptQuery;
    use dialog_query::query::Output as _;
    use dialog_query::rule::DeductiveRuleDescriptor;
    use dialog_query::{
        ConceptConclusion, Parameters, ResolverConclusion, ResolverQuery, Term, the,
    };
    use dialog_storage::provider::storage::VolatileSpace;
    use std::collections::BTreeSet;

    type Operator = Peer<VolatileSpace, dialog_peer::Session>;

    /// The handle of the branch's root node.
    fn root_of(branch: &Branch) -> Entity {
        let revision = branch.revision().expect("branch has a revision");
        Entity::from_node(revision.tree.hash()).expect("a node entity")
    }

    /// Commit a handful of facts and return the branch and its root's
    /// handle.
    async fn committed_branch(
        repo: &Repository<impl dialog_capability::Principal>,
        operator: &Operator,
    ) -> anyhow::Result<(Branch, Entity)> {
        let branch = repo.branch("main").open().perform(operator).await?;
        let mut tx = branch.transaction();
        for at in 0..8 {
            tx = tx.assert(
                the!("test/name")
                    .of(Entity::new()?)
                    .is(format!("entry-{at}")),
            );
        }
        tx.commit().publish().perform(operator).await?;
        let root = root_of(&branch);
        Ok((branch, root))
    }

    /// Commit `count` facts with padded values: enough leaf weight
    /// forces an index root, so spans and descent run against a real
    /// multi-level tree.
    async fn committed_wide_branch(
        repo: &Repository<impl dialog_capability::Principal>,
        operator: &Operator,
        count: usize,
    ) -> anyhow::Result<(Branch, Entity)> {
        let branch = repo.branch("main").open().perform(operator).await?;
        let pad = "p".repeat(160);
        let mut tx = branch.transaction();
        for at in 0..count {
            tx = tx.assert(
                the!("test/name")
                    .of(Entity::new()?)
                    .is(format!("entry-{at}-{pad}")),
            );
        }
        tx.commit().publish().perform(operator).await?;
        let root = root_of(&branch);
        Ok((branch, root))
    }

    /// The resolver `name` over the handle `of`, with each of `slots`
    /// bound to a variable of its own name.
    fn ask(name: &str, of: &Entity, slots: &[&str]) -> ResolverQuery {
        let mut wanted = serde_json::Map::new();
        for slot in slots {
            wanted.insert(
                slot.to_string(),
                serde_json::json!({ "?": { "name": slot } }),
            );
        }
        let query: ResolverQuery =
            serde_json::from_value(serde_json::json!({ "assert": name, "where": wanted }))
                .unwrap_or_else(|error| panic!("{name} deserializes: {error}"));
        let mut terms = Parameters::new();
        terms.insert("of".into(), Term::from(of.clone()).into());
        query.with_parameters(&terms)
    }

    const NODE: &[&str] = &[
        "kind",
        "size",
        "count",
        "scale",
        "novelty",
        "version",
        "fanout-exponent",
        "max-separator",
        "inline-n",
        "spill-prefix",
        "max-segment",
        "frame-ceiling-factor",
        "anchor-selector",
        "entry-overhead",
        "key-overhead",
        "link-overhead",
    ];
    const SPAN: &[&str] = &[
        "span",
        "at",
        "node",
        "separator",
        "until",
        "scale",
        "rank",
        "novelty",
    ];
    const ENTRY: &[&str] = &[
        "entry",
        "at",
        "key",
        "rank",
        "state",
        "retraction",
        "origin",
        "edition",
        "cause",
        "collapsed",
        "supersedes",
        "spill",
        "blob",
        "blob-size",
        "blob-version",
        "span",
    ];

    async fn rows(
        branch: &Branch,
        operator: &Operator,
        query: ResolverQuery,
    ) -> Vec<ResolverConclusion> {
        branch
            .query()
            .select(query)
            .perform(operator)
            .try_vec()
            .await
            .expect("the resolver answers")
    }

    /// [`rows`] through an environment that counts block reads.
    async fn counted(
        branch: &Branch,
        env: &Counting<Operator>,
        query: ResolverQuery,
    ) -> Vec<ResolverConclusion> {
        branch
            .query()
            .select(query)
            .perform(env)
            .try_vec()
            .await
            .expect("the resolver answers")
    }

    fn unsigned(row: &ResolverConclusion, slot: &str) -> u128 {
        match row.get(slot) {
            Some(Value::UnsignedInt(value)) => *value,
            other => panic!("expected unsigned `{slot}`, got {other:?}"),
        }
    }

    fn text(row: &ResolverConclusion, slot: &str) -> String {
        match row.get(slot) {
            Some(Value::String(value)) => value.clone(),
            other => panic!("expected string `{slot}`, got {other:?}"),
        }
    }

    fn bytes(row: &ResolverConclusion, slot: &str) -> Vec<u8> {
        match row.get(slot) {
            Some(Value::Bytes(value)) => value.clone(),
            other => panic!("expected bytes `{slot}`, got {other:?}"),
        }
    }

    fn entity(row: &ResolverConclusion, slot: &str) -> Entity {
        match row.get(slot) {
            Some(Value::Entity(value)) => value.clone(),
            other => panic!("expected entity `{slot}`, got {other:?}"),
        }
    }

    /// Every node the root reaches, by reading spans one node at a time.
    async fn reachable(branch: &Branch, operator: &Operator, root: &Entity) -> BTreeSet<Entity> {
        let mut all = BTreeSet::new();
        let mut frontier = vec![root.clone()];
        while let Some(next) = frontier.pop() {
            for span in rows(branch, operator, ask("tree/span", &next, &["node"])).await {
                frontier.push(entity(&span, "node"));
            }
            all.insert(next);
        }
        all
    }

    /// A rule that names its nodes by a fact, `probe/known`, and reads
    /// `resolver` over each, concluding `conclusion`.
    fn known(conclusion: serde_json::Value, premise: serde_json::Value) -> DeductiveRuleDescriptor {
        serde_json::from_value(serde_json::json!({
            "deduce": { "with": conclusion },
            "when": [
                {
                    "assert": { "with": {
                        "known": { "the": "probe/known", "as": "text:" }
                    }},
                    "where": {
                        "this": { "?": { "name": "this" } },
                        "known": { "?": { "name": "known" } }
                    }
                },
                premise
            ]
        }))
        .expect("a rule descriptor")
    }

    /// `tree/node` says what a node is and the format it was written
    /// under, every field of it, in one row.
    #[dialog_common::test]
    async fn it_reads_what_a_node_is() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let (branch, root) = committed_branch(&repo, &operator).await?;

        let answered = rows(&branch, &operator, ask("tree/node", &root, NODE)).await;
        assert_eq!(answered.len(), 1, "one row per node: {answered:?}");
        let row = &answered[0];
        assert!(["index", "segment"].contains(&text(row, "kind").as_str()));
        assert!(unsigned(row, "size") > 0, "the node has a byte size");
        assert!(unsigned(row, "count") > 0, "the node has slots");
        for slot in NODE {
            assert!(row.contains_key(*slot), "`{slot}` is yielded: {row:?}");
        }
        assert!(unsigned(row, "fanout-exponent") > 0, "a tree branches");
        assert!(unsigned(row, "version") > 0, "a node has a layout");
        Ok(())
    }

    /// `tree/block` yields the node's block as stored: it hashes to the
    /// node's handle and is as long as `tree/node` says.
    #[dialog_common::test]
    async fn it_reads_a_nodes_block() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let (branch, root) = committed_branch(&repo, &operator).await?;

        let node = rows(&branch, &operator, ask("tree/node", &root, &["size"])).await;
        let block = rows(&branch, &operator, ask("tree/block", &root, &["bytes"])).await;
        assert_eq!(block.len(), 1, "one row per node");
        let block = bytes(&block[0], "bytes");
        assert_eq!(block.len() as u128, unsigned(&node[0], "size"));
        assert_eq!(
            Some(*Blake3Hash::hash(&block).as_bytes()),
            root.node_hash(),
            "the block is the one the handle names"
        );
        Ok(())
    }

    /// A write to a tree with an index root can ride the root as a
    /// buffered operation rather than reach a segment. `tree/entry` of
    /// the root yields each such operation whole, naming the span it is
    /// buffered against, and the root's `novelty` counts them.
    #[dialog_common::test]
    async fn it_reads_the_operations_an_index_buffers() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let (branch, _) = committed_wide_branch(&repo, &operator, 800).await?;
        branch
            .transaction()
            .assert(the!("test/name").of(Entity::new()?).is("late".to_string()))
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        let root = root_of(&branch);

        let node = rows(&branch, &operator, ask("tree/node", &root, NODE)).await;
        assert_eq!(text(&node[0], "kind"), "index");
        let buffered = unsigned(&node[0], "novelty");
        assert!(buffered > 0, "the late write rides the root");
        let spans: Vec<Entity> = rows(&branch, &operator, ask("tree/span", &root, SPAN))
            .await
            .iter()
            .map(|row| entity(row, "span"))
            .collect();
        let entries = rows(&branch, &operator, ask("tree/entry", &root, ENTRY)).await;
        assert_eq!(entries.len() as u128, buffered, "one row per buffered op");
        for row in &entries {
            assert!(
                spans.contains(&entity(row, "span")),
                "a buffered op names a span of the node: {row:?}"
            );
            assert_eq!(text(row, "state"), "asserted");
        }
        Ok(())
    }

    /// A tree wide enough for an index root: one span per child, the
    /// ranges contiguous, each span named by its node and position and
    /// each child by a handle, and the descent reaches segments whose
    /// entries come whole, one row each.
    #[dialog_common::test]
    async fn it_descends_a_multi_level_tree() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let (branch, root) = committed_wide_branch(&repo, &operator, 800).await?;

        let node = rows(&branch, &operator, ask("tree/node", &root, NODE)).await;
        assert_eq!(
            text(&node[0], "kind"),
            "index",
            "800 padded entries outgrow a segment"
        );
        let spans = rows(&branch, &operator, ask("tree/span", &root, SPAN)).await;
        assert_eq!(
            spans.len() as u128,
            unsigned(&node[0], "count"),
            "one span per child"
        );
        assert_eq!(
            rows(&branch, &operator, ask("tree/entry", &root, ENTRY))
                .await
                .len() as u128,
            unsigned(&node[0], "novelty"),
            "an index's entries are the operations it buffers"
        );
        assert!(
            bytes(&spans[0], "separator").is_empty(),
            "the first span starts at the least key"
        );
        assert!(
            bytes(spans.last().unwrap(), "until").is_empty(),
            "the last span runs to the end"
        );
        for pair in spans.windows(2) {
            assert_eq!(
                bytes(&pair[0], "until"),
                bytes(&pair[1], "separator"),
                "a span ends where the next begins"
            );
        }
        let root_hash = base58::ToBase58::to_base58(&root.node_hash().unwrap()[..]);
        for (at, span) in spans.iter().enumerate() {
            assert_eq!(unsigned(span, "at"), at as u128);
            assert_eq!(
                entity(span, "span").as_str(),
                format!("span:{root_hash}/{at}"),
                "a span is named by its node and its position"
            );
            assert!(
                entity(span, "node").node_hash().is_some(),
                "a child is a handle"
            );
        }

        let mut entries = 0;
        let mut frontier: Vec<Entity> = spans.iter().map(|span| entity(span, "node")).collect();
        while let Some(child) = frontier.pop() {
            let child_node = rows(
                &branch,
                &operator,
                ask("tree/node", &child, &["kind", "count"]),
            )
            .await;
            assert_eq!(child_node.len(), 1, "a child answers tree/node");
            let below = rows(&branch, &operator, ask("tree/span", &child, &["node"])).await;
            if text(&child_node[0], "kind") == "segment" {
                assert!(below.is_empty(), "a segment has no spans");
                let found = rows(&branch, &operator, ask("tree/entry", &child, ENTRY)).await;
                assert_eq!(
                    found.len() as u128,
                    unsigned(&child_node[0], "count"),
                    "one row per entry"
                );
                let named: BTreeSet<Entity> =
                    found.iter().map(|row| entity(row, "entry")).collect();
                assert_eq!(named.len(), found.len(), "no two entries share an entity");
                for (at, entry) in found.iter().enumerate() {
                    assert_eq!(unsigned(entry, "at"), at as u128);
                    assert!(!bytes(entry, "key").is_empty(), "an entry has a key");
                    assert!(entry.contains_key("rank"), "and its key a rank");
                    assert_eq!(text(entry, "state"), "asserted");
                }
                entries += found.len();
            } else {
                frontier.extend(below.iter().map(|span| entity(span, "node")));
            }
        }
        assert!(
            entries >= 800,
            "the descent reaches every fact's entries: {entries}"
        );
        Ok(())
    }

    /// Every entry of every segment the root reaches.
    async fn entries_under(
        branch: &Branch,
        operator: &Operator,
        root: &Entity,
    ) -> Vec<ResolverConclusion> {
        let mut entries = Vec::new();
        for node in reachable(branch, operator, root).await {
            entries.extend(rows(branch, operator, ask("tree/entry", &node, ENTRY)).await);
        }
        entries
    }

    /// An entry comes whole. A value past the inline threshold spills,
    /// and its entry names it as an `asset:` that `tree/value` reads
    /// back; an inline value's entry has no `spill` at all. A versioned
    /// commit's entries carry their claim's origin and edition.
    #[dialog_common::test]
    async fn it_reads_an_entry_whole() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let big = "x".repeat(10 * 1024);
        branch
            .transaction()
            .assert(the!("test/big").of(Entity::new()?).is(big.clone()))
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        let root = root_of(&branch);
        let entries = entries_under(&branch, &operator, &root).await;
        assert!(!entries.is_empty(), "the committed tree has entries");
        assert!(
            entries
                .iter()
                .any(|row| !bytes(row, "origin").is_empty() && row.contains_key("edition")),
            "a versioned commit stamps its claims: {entries:?}"
        );

        let spill = entries
            .iter()
            .find_map(|row| match row.get("spill") {
                Some(Value::Entity(asset)) => Some(asset.clone()),
                _ => None,
            })
            .expect("the 10 KiB value spilled");
        assert!(
            spill.as_str().starts_with("asset:"),
            "a spill is an asset: {spill}"
        );

        let values = rows(
            &branch,
            &operator,
            ask("tree/value", &spill, &["size", "bytes"]),
        )
        .await;
        assert_eq!(values.len(), 1, "one row per value");
        let size = unsigned(&values[0], "size");
        assert!(
            size >= big.len() as u128,
            "the value is whole ({size} bytes)"
        );
        assert_eq!(bytes(&values[0], "bytes").len() as u128, size);

        // A node's handle names no spilled value, and a spilled value's
        // names no node.
        assert!(
            rows(&branch, &operator, ask("tree/value", &root, &["size"]))
                .await
                .is_empty()
        );
        assert!(
            rows(&branch, &operator, ask("tree/node", &spill, &["kind"]))
                .await
                .is_empty()
        );

        // Enough small facts to fill segments: their entries have no
        // spill, and none is a blob record.
        let (branch, root) = committed_wide_branch(&repo, &operator, 800).await?;
        let entries = entries_under(&branch, &operator, &root).await;
        assert!(
            entries.iter().any(|row| !row.contains_key("spill")),
            "an inline value's entry has no spill"
        );
        assert!(
            entries.iter().all(|row| !row.contains_key("blob")
                && !row.contains_key("blob-size")
                && !row.contains_key("blob-version")),
            "an entry that is no blob record has no blob slots"
        );
        Ok(())
    }

    /// However many resolvers a query asks of one node, the environment
    /// reads its block once at most: a node it already keeps is not read
    /// again at all.
    #[dialog_common::test]
    async fn it_reads_a_node_once_for_every_part_asked() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let (branch, root) = committed_wide_branch(&repo, &operator, 800).await?;

        let env = Counting::new(operator.clone());
        counted(&branch, &env, ask("tree/node", &root, NODE)).await;
        counted(&branch, &env, ask("tree/span", &root, SPAN)).await;
        counted(&branch, &env, ask("tree/block", &root, &["bytes"])).await;
        assert!(
            env.block_reads() <= 1,
            "three parts of one node are one read of its block at most: {}",
            env.block_reads()
        );
        Ok(())
    }

    /// A handle that names no node the environment can reach, an entity
    /// that is no handle, and a value that is no entity each yield no
    /// rows and no error.
    #[dialog_common::test]
    async fn it_yields_nothing_for_what_is_not_a_reachable_node() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let (branch, root) = committed_branch(&repo, &operator).await?;

        let unknown = Entity::from_node(&[7u8; 32])?;
        let other: Entity = "user:alice".parse()?;
        for handle in [&unknown, &other] {
            let answered = rows(&branch, &operator, ask("tree/node", handle, NODE)).await;
            assert!(answered.is_empty(), "no rows for {handle}: {answered:?}");
        }

        let reference = base58::ToBase58::to_base58(&root.node_hash().unwrap()[..]);
        let mut terms = Parameters::new();
        terms.insert("of".into(), Term::from(Value::String(reference)).into());
        let by_string = ask("tree/node", &root, NODE).with_parameters(&terms);
        assert!(
            rows(&branch, &operator, by_string).await.is_empty(),
            "a node is asked for by its handle, not by a string of its hash"
        );

        let mut terms = Parameters::new();
        terms.insert("of".into(), Term::<Value>::blank().into());
        let blank = ask("tree/node", &root, NODE).with_parameters(&terms);
        assert!(
            rows(&branch, &operator, blank).await.is_empty(),
            "a resolver given no handle finds no node of its own accord"
        );
        Ok(())
    }

    /// Content addressing keeps history navigable: after a second
    /// commit the old root still answers, and the new root differs.
    #[dialog_common::test]
    async fn it_keeps_old_roots_readable() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let (branch, first) = committed_branch(&repo, &operator).await?;

        branch
            .transaction()
            .assert(the!("test/name").of(Entity::new()?).is("later".to_string()))
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        let second = root_of(&branch);
        assert_ne!(first, second, "the root moved");
        for root in [&first, &second] {
            let answered = rows(&branch, &operator, ask("tree/node", root, &["kind"])).await;
            assert_eq!(answered.len(), 1, "root {root} answers");
        }
        Ok(())
    }

    /// A transaction's query reads through the same environment, so the
    /// resolvers answer in its as-if-committed view too.
    #[dialog_common::test]
    async fn it_serves_resolvers_in_transaction_queries() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let (branch, root) = committed_branch(&repo, &operator).await?;

        let tx = branch.transaction();
        let answered: Vec<ResolverConclusion> = tx
            .query()
            .select(ask("tree/node", &root, &["kind"]))
            .perform(&operator)
            .try_vec()
            .await?;
        assert_eq!(answered.len(), 1, "a transaction's query serves tree/node");
        Ok(())
    }

    /// A rule whose body is a resolver alone cannot be installed: nothing
    /// in it says which nodes, and a resolver does not go looking.
    #[dialog_common::test]
    fn it_refuses_a_rule_that_names_no_nodes() {
        let descriptor: DeductiveRuleDescriptor = serde_json::from_value(serde_json::json!({
            "deduce": { "with": {
                "kind": { "the": "probe/node-kind", "as": "text:" }
            }},
            "when": [{
                "assert": "tree/node",
                "where": {
                    "of": { "?": { "name": "this" } },
                    "kind": { "?": { "name": "kind" } }
                }
            }]
        }))
        .expect("a rule descriptor");
        let refused = descriptor
            .compile()
            .expect_err("the rule needs its node given");
        assert!(
            format!("{refused:?}").contains("RequiredBindings"),
            "refused for the handle nothing binds: {refused:?}"
        );
    }

    /// The branch's root reaches a rule as a handle: `dialog.branch/tree`
    /// is the root's entity, and a rule joins it into `tree/span` and
    /// each child on into `tree/node`, deriving one row per child on the
    /// child's own entity.
    #[dialog_common::test]
    async fn it_derives_a_row_per_child_from_the_root() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let (branch, _) = committed_wide_branch(&repo, &operator, 800).await?;

        let descriptor: DeductiveRuleDescriptor = serde_json::from_value(serde_json::json!({
            "deduce": { "with": {
                "parent": { "the": "probe/child-parent", "as": "entity:" },
                "kind": { "the": "probe/child-kind", "as": "text:" }
            }},
            "when": [
                {
                    "assert": { "with": {
                        "tree": { "the": "dialog.branch/tree", "as": "entity:" }
                    }},
                    "where": {
                        "this": { "?": { "name": "branch" } },
                        "tree": { "?": { "name": "parent" } }
                    }
                },
                {
                    "assert": "tree/span",
                    "where": {
                        "of": { "?": { "name": "parent" } },
                        "node": { "?": { "name": "this" } }
                    }
                },
                {
                    "assert": "tree/node",
                    "where": {
                        "of": { "?": { "name": "this" } },
                        "kind": { "?": { "name": "kind" } }
                    }
                }
            ]
        }))?;
        let rule = descriptor.compile().expect("the rule compiles");
        let conclusion = rule.conclusion().clone();
        branch
            .transaction()
            .assert(&rule)
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        // Installing the rule committed, so read the root it left.
        let root = root_of(&branch);
        let spans = rows(&branch, &operator, ask("tree/span", &root, &["node"])).await;
        assert!(spans.len() > 1, "the root is an index: {spans:?}");
        let expected: BTreeSet<Entity> = spans.iter().map(|span| entity(span, "node")).collect();

        let mut terms = Parameters::new();
        terms.insert("this".into(), Term::var("this"));
        terms.insert("parent".into(), Term::var("parent"));
        terms.insert("kind".into(), Term::var("kind"));
        let derived: Vec<ConceptConclusion> = branch
            .query()
            .select(ConceptQuery {
                predicate: conclusion,
                terms,
            })
            .perform(&operator)
            .try_vec()
            .await?;
        let children: BTreeSet<Entity> = derived.iter().map(|row| row.entity().clone()).collect();
        assert_eq!(derived.len(), spans.len(), "one row per child: {derived:?}");
        assert_eq!(children, expected, "each row is on its own child");
        for row in &derived {
            let parent: Entity = row.get("parent")?;
            assert_eq!(parent, root, "every child names the root as its parent");
        }
        Ok(())
    }

    /// A concept of nodes whose rule names its nodes by a fact: the rule
    /// installs with no resolver listing anything, answers for the nodes
    /// the facts name and for no other, and looks one up by `this`.
    ///
    /// That a node no fact names is never read is the planner's doing
    /// and is pinned where a plan can be seen
    /// (`it_is_planned_after_the_fact_that_names_its_node` in
    /// `dialog-query`): here every node of a tree this replica wrote is
    /// already kept by the environment, so no read of one would show.
    #[dialog_common::test]
    async fn it_reads_only_the_nodes_a_fact_names() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let (branch, _) = committed_wide_branch(&repo, &operator, 800).await?;

        let rule = known(
            serde_json::json!({ "kind": { "the": "probe/node-kind", "as": "text:" } }),
            serde_json::json!({
                "assert": "tree/node",
                "where": {
                    "of": { "?": { "name": "this" } },
                    "kind": { "?": { "name": "kind" } }
                }
            }),
        )
        .compile()
        .expect("a rule that names its nodes compiles");
        let conclusion = rule.conclusion().clone();
        branch
            .transaction()
            .assert(&rule)
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        // Name two nodes of the tree as it now stands: its root and one
        // child. The facts are session facts, so naming them moves no root.
        let root = root_of(&branch);
        let children: Vec<Entity> = rows(&branch, &operator, ask("tree/span", &root, &["node"]))
            .await
            .iter()
            .map(|span| entity(span, "node"))
            .collect();
        // The root and the first child are named; the second child is
        // a node no fact names. How many children the root has depends
        // on where the random entities cut the tree, and two is enough.
        assert!(
            children.len() > 1,
            "the root is an index with a child no fact will name: {children:?}"
        );
        let named = children[0].clone();
        let unnamed = children[1].clone();
        branch
            .overlay()
            .assert(the!("probe/known").of(root.clone()).is("yes".to_string()))?
            .assert(the!("probe/known").of(named.clone()).is("yes".to_string()))?;

        let select = |this: Term<Entity>| {
            let mut terms = Parameters::new();
            terms.insert("this".into(), this.into());
            terms.insert("kind".into(), Term::var("kind"));
            ConceptQuery {
                predicate: conclusion.clone(),
                terms,
            }
        };
        let answer = async |this: Term<Entity>| -> anyhow::Result<BTreeSet<Entity>> {
            let derived: Vec<ConceptConclusion> = branch
                .query()
                .select(select(this))
                .perform(&operator)
                .try_vec()
                .await?;
            Ok(derived.iter().map(|row| row.entity().clone()).collect())
        };

        assert_eq!(
            answer(Term::var("this")).await?,
            BTreeSet::from([root, named.clone()]),
            "asked for everything, the nodes the facts name"
        );
        assert_eq!(
            answer(Term::from(named.clone())).await?,
            BTreeSet::from([named]),
            "a named node is its one row"
        );
        assert!(
            answer(Term::from(unnamed)).await?.is_empty(),
            "a node no fact names is no row"
        );
        Ok(())
    }

    /// A node's children are read through the node: a concept keyed by
    /// the parent lists the children of one node from that node's block
    /// alone, and reads none of the children.
    #[dialog_common::test]
    async fn it_lists_the_children_of_a_given_node_from_its_block() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let (branch, _) = committed_wide_branch(&repo, &operator, 800).await?;

        let rule = known(
            serde_json::json!({
                "child": { "the": "probe/node-child", "as": "entity:", "pick": "all" }
            }),
            serde_json::json!({
                "assert": "tree/span",
                "where": {
                    "of": { "?": { "name": "this" } },
                    "node": { "?": { "name": "child" } }
                }
            }),
        )
        .compile()
        .expect("a rule keyed by the parent compiles");
        let conclusion = rule.conclusion().clone();
        branch
            .transaction()
            .assert(&rule)
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let root = root_of(&branch);
        branch
            .overlay()
            .assert(the!("probe/known").of(root.clone()).is("yes".to_string()))?;

        let mut terms = Parameters::new();
        terms.insert("this".into(), Term::from(root.clone()).into());
        terms.insert("child".into(), Term::var("child"));
        let env = Counting::new(operator.clone());
        let derived: Vec<ConceptConclusion> = branch
            .query()
            .select(ConceptQuery {
                predicate: conclusion,
                terms,
            })
            .perform(&env)
            .try_vec()
            .await?;
        let mut children = BTreeSet::new();
        for row in &derived {
            children.insert(row.get::<Entity>("child")?);
        }
        assert!(children.len() > 1, "the root is an index: {derived:?}");
        assert!(
            env.block_reads() <= 1,
            "the node's own block at most; no child's is read: {}",
            env.block_reads()
        );

        let spans = rows(&branch, &operator, ask("tree/span", &root, &["node"])).await;
        let expected: BTreeSet<Entity> = spans.iter().map(|span| entity(span, "node")).collect();
        assert_eq!(children, expected, "every child of the node, and no other");
        Ok(())
    }
}

#[cfg(test)]
mod ordered_relation_tests {
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use crate::helpers::test_repo;
    use dialog_corpus::position::{Bias, Position, insert};
    use dialog_corpus::{
        Directory, Entity, Fact, FactViewStream as _, Relation as CorpusRelation, Selector,
        Sequence, Symbol, Value,
    };
    use dialog_peer::helpers::test_session_with_peer;
    use dialog_query::AttributeStatement;
    use dialog_query::attribute::Relation;
    use futures_util::TryStreamExt as _;
    use std::ops::RangeBounds;
    use std::str::FromStr as _;

    /// Derive the position for `member` in the given range, biased by
    /// the member's entity reference.
    fn place(member: &Entity, range: impl RangeBounds<Position>) -> Position {
        let bias = Bias::derive(member.to_string().as_bytes());
        insert(&bias, range).expect("position derives")
    }

    /// A membership fact: `[list  test.list/<position>  member]`.
    fn membership(list: &Entity, position: &Position, member: &Entity) -> AttributeStatement {
        let domain = Symbol::from_str("test.list").expect("domain parses");
        let attribute = CorpusRelation::compose(&domain, position.clone()).expect("attribute fits");
        AttributeStatement {
            the: Relation::from(attribute),
            of: list.clone(),
            is: Value::Entity(member.clone()),
            cardinality: None,
        }
    }

    /// An ordered collection encoded as position-bearing attributes
    /// comes back from ONE prefix range scan already sorted — appends,
    /// prepend-free insertion between neighbors and all.
    #[dialog_common::test]
    async fn it_reads_ordered_members_from_one_scan() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let list = Entity::new()?;
        let apples = Entity::new()?;
        let bananas = Entity::new()?;
        let milk = Entity::new()?;
        let bread = Entity::new()?;

        // Build the list by appending, then wedge bread between apples
        // and bananas — the classic insert-in-the-middle.
        let at_apples = place(&apples, ..);
        let at_bananas = place(&bananas, &at_apples..);
        let at_milk = place(&milk, &at_bananas..);
        let at_bread = place(&bread, &at_apples..&at_bananas);

        branch
            .transaction()
            .assert(membership(&list, &at_apples, &apples))
            .assert(membership(&list, &at_bananas, &bananas))
            .assert(membership(&list, &at_milk, &milk))
            .assert(membership(&list, &at_bread, &bread))
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        // A dictionary entry lives in the same domain: the disjoint
        // name shapes (symbols start lowercase, positions uppercase)
        // let one scan serve both.
        let domain = Symbol::from_str("test.list")?;
        let title = CorpusRelation::compose(&domain, Symbol::from_str("title")?)?;
        branch
            .transaction()
            .assert(AttributeStatement {
                the: Relation::from(title),
                of: list.clone(),
                is: Value::String("Groceries".into()),
                cardinality: None,
            })
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        // One contiguous range scan of the list's domain.
        let members: Vec<Fact> = branch
            .claims()
            .select(Selector::new().of(list.clone()).with_domain(&domain))
            .perform(&operator)
            .await?
            .owned()
            .try_collect()
            .await?;

        let attributes: Vec<String> = members.iter().map(|fact| fact.the.to_string()).collect();
        let mut sorted = attributes.clone();
        sorted.sort();
        assert_eq!(attributes, sorted, "the scan streams in position order");

        // Classify the scan by name shape: named entries into a
        // directory, position-named members into a sequence.
        let mut fields: Directory<Value> = Directory::new();
        let mut sequence: Sequence<Value> = Sequence::new();
        for fact in &members {
            let named = fields.admit(&fact.the, fact.is.clone());
            let ordered = sequence.admit(&fact.the, fact.is.clone());
            assert!(named != ordered, "every entry lands in exactly one");
        }

        assert_eq!(
            fields.get(&Symbol::from_str("title")?),
            Some(&Value::String("Groceries".into())),
            "the dictionary entry reads by name"
        );

        let expected: Vec<Value> = [&apples, &bread, &bananas, &milk]
            .into_iter()
            .map(|member| Value::Entity(member.clone()))
            .collect();
        let values: Vec<Value> = sequence.values().cloned().collect();
        assert_eq!(values, expected, "members arrive in list order");

        // The sequence's edge positions are the bounds for the next
        // insertion: append after the last member.
        assert_eq!(sequence.first_position(), Some(&at_apples));
        assert_eq!(sequence.last_position(), Some(&at_milk));
        let eggs = Entity::new()?;
        let at_eggs = place(&eggs, sequence.last_position().expect("nonempty")..);
        assert!(
            at_eggs > at_milk,
            "the appended position sorts after every member"
        );
        Ok(())
    }
}

#[cfg(test)]
mod transient_pattern_tests {
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use anyhow::Result;
    use dialog_corpus::{Composite, Entity, Value};
    use dialog_peer::helpers::test_session_with_peer;
    use dialog_query::concept::query::ConceptQuery;
    use dialog_query::query::Output as _;
    use dialog_query::types::Any;
    use dialog_query::{
        ConceptDescriptor, DeductiveRule, MapPattern, Parameters, Pattern, Premise, Proposition,
        Term, the,
    };

    use crate::helpers::test_repo;
    use crate::rules::source_attr;

    fn text(value: &str) -> Value {
        Value::String(value.into())
    }

    fn concept(field: &str, relation: &str, value_type: &str) -> ConceptDescriptor {
        serde_json::from_value(serde_json::json!({
            "with": { field: { "the": relation, "as": value_type, "cardinality": "many" } }
        }))
        .expect("a concept")
    }

    /// A rule whose map pattern holds a constant map: a query layer
    /// stages it with its body, as it stages any rule.
    fn heading_rule() -> Result<DeductiveRule> {
        let title: dialog_corpus::Relation = "note/title".parse()?;
        let meta: dialog_corpus::Relation = "note/meta".parse()?;
        let empty: Value = Composite::map(Vec::<(Value, Value)>::new())?.into();
        let mut terms = Parameters::new();
        terms.insert("this".into(), Term::var("this"));
        terms.set(
            "payload".into(),
            Pattern::Map(
                MapPattern::new([
                    (Value::Symbol(title), Pattern::Term(Term::var("heading"))),
                    (Value::Symbol(meta), Pattern::Term(Term::Constant(empty))),
                ])?
                .with_rest(Term::<Any>::blank()),
            ),
        );
        let premise = Premise::Assert(Proposition::Concept(ConceptQuery {
            predicate: concept("payload", "note/payload", "composite:map"),
            terms,
        }));
        Ok(DeductiveRule::new(
            concept("heading", "note/heading", "text:"),
            vec![premise],
        )?)
    }

    #[dialog_common::test]
    async fn it_runs_a_pattern_rule_from_a_transient_query_overlay() -> Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let titled = Composite::record([
            (
                "note/title".parse::<dialog_corpus::Relation>()?,
                text("Buy milk"),
            ),
            (
                "note/done".parse::<dialog_corpus::Relation>()?,
                Value::Boolean(false),
            ),
            (
                "note/meta".parse::<dialog_corpus::Relation>()?,
                Composite::map(Vec::<(Value, Value)>::new())?.into(),
            ),
        ])?;
        let milk: Entity = "id:milk".parse()?;
        branch
            .transaction()
            .assert(the!("note/payload").of(milk.clone()).is(titled))
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let rule = heading_rule()?;
        let mut terms = Parameters::new();
        terms.insert("this".into(), Term::var("this"));
        terms.insert("heading".into(), Term::var("heading"));
        let query = ConceptQuery {
            predicate: concept("heading", "note/heading", "text:"),
            terms,
        };
        let layer = branch.with(&rule);
        let staged: Vec<_> = layer
            .changes()
            .clone()
            .into_instructions()
            .into_iter()
            .collect();
        assert!(
            staged
                .iter()
                .any(|instruction| instruction.fact().of == rule.this())
        );
        assert!(staged.iter().any(|instruction| {
            instruction.asserted().is_some_and(|fact| {
                fact.of == rule.this() && fact.the == source_attr() && fact.is == rule.stored()
            })
        }));

        let rows = layer.select(query).perform(&operator).try_vec().await?;
        assert_eq!(rows.len(), 1);
        assert_eq!(*rows[0].entity(), milk);
        assert_eq!(
            rows[0].source().value_of("heading"),
            Some(&text("Buy milk"))
        );
        Ok(())
    }
}

#[cfg(test)]
mod laid_reach_tests {
    use super::*;

    /// A read naming no relation pays the per-row laid-only check only
    /// where its prefix or its range may reach `dialog.n`: an entity-only
    /// read and one whose range or prefix covers the namespace do; one
    /// whose prefix lies elsewhere, or whose range lies wholly below or
    /// above it, does not, and a read naming its relation never does.
    #[test]
    fn it_checks_rows_only_where_a_read_may_reach_a_laid_relation() -> anyhow::Result<()> {
        let entity: Entity = "doc:1".parse()?;
        let reaches = |selector: Selector<Constrained>| unnamed_may_reach_laid(&selector);
        assert!(reaches(Selector::new().of(entity.clone())));
        assert!(reaches(Selector::new().the_starting_with("dialog.")));
        assert!(reaches(
            Selector::new().the_starting_with("dialog.n.report")
        ));
        assert!(reaches(
            Selector::new()
                .the_at_least("dialog.a")
                .the_at_most("dialog.z")
        ));
        assert!(reaches(Selector::new().the_at_least("dialog.n.c")));
        assert!(!reaches(Selector::new().the_starting_with("xyz.")));
        assert!(!reaches(Selector::new().the_at_most("dialog.m")));
        assert!(!reaches(Selector::new().the_less_than("dialog.n")));
        assert!(!reaches(
            Selector::new()
                .the_greater_than("dialog.o")
                .of(entity.clone())
        ));
        assert!(!reaches(
            Selector::new().the_at_least("xyz.a").the_at_most("xyz.z")
        ));
        assert!(!reaches(Selector::new().the("xyz.t/name".parse()?)));
        assert!(!reaches(
            Selector::new().the("dialog.n.report.q1/c0".parse()?)
        ));
        Ok(())
    }
}
