//! What a layer of a stack is, by its name, and the names of the layers
//! every stack has.
//!
//! A stack reads several layers as one (see [`Stack`](crate::Stack)):
//! the **primary**, a branch, and the layers beside it. A layer's name
//! says what it is, by its scheme, and nothing has to declare it:
//!
//! - [`MEMORY`] is the primary, the branch itself, and `memory:<name>` a
//!   durable layer, a tree the primary points at;
//! - [`SESSION`] is the stack's own layer, in memory, and
//!   `session:<name>` a session layer, in memory too;
//! - [`CHANNEL`] is the loopback, the channel a command lands in, and
//!   `channel:<name>` a channel, whose rows live one tick.
//!
//! Where a row lies is a dimension of the row (`in:`), said by the
//! descriptor that reads or writes it (see
//! [`AttributeDescriptor::in_layer`](dialog_query::AttributeDescriptor::in_layer)):
//! a write with no layer named lands in the primary, a read with none
//! reads every layer. A session layer and a channel exist by name: the
//! first write into one creates it, and before that it reads as empty,
//! so a name can never dangle. A name with any other scheme is no
//! layer: a rule naming one is refused when it is installed
//! ([`CommitError::UnknownLayer`]), and one bound at run time, a layer a
//! rule's body binds, reads nothing and takes no write.
//!
//! A **durable** layer, `memory:<name>` ([`LayerType::Branch`]), is the
//! one layer still declared, on the primary, and replicated with it:
//!
//! ```text
//! memory:notes   dialog.layer/type     branch:
//! ```
//!
//! It has no head of its own: it is the tree the primary points at. The
//! primary holds, keyed by the layer's entity, the meta branch's
//! `dialog.branch/revision`, naming the entity of the revision the layer
//! stands at ([`Revision::entity`]), and beside it `dialog.branch/tree`,
//! that revision's tree hash in base58, as the meta branch renders a
//! branch's tree, so the tree is found without the revision. A dispatch
//! that writes into the layer builds the layer's new tree and names it
//! in the same commit of the primary, so the primary's history says which
//! tree of each durable layer goes with each of its own:
//!
//! ```text
//! memory:notes   dialog.branch/revision   <its revision's entity>
//! memory:notes   dialog.branch/tree       "<its tree, base58>"
//! ```
//!
//! The durable declarations in force are resolved from two places, the
//! second outranking the first: the primary's tree and the primary's
//! session store. A `dialog.layer/type` fact naming `session:` or
//! `channel:`, which earlier releases wrote to declare those layers, is
//! read as nothing: the name says what such a layer is. The
//! `dialog.layer/store` declarations of earlier builds are not read
//! either.
//!
//! A **channel** ([`Channel`](crate::Channel)) holds a row for one tick:
//! what a dispatch writes into it (`.at(..)`, a rule head whose
//! descriptor names it, or, for [`CHANNEL`], a command, whose concept
//! carries the `dialog.concept/transient` marker) is the next tick's
//! stimulus, read as a row of the channel, and is gone after that tick;
//! once the dispatch has published, it lands on the channel's outside
//! end. A channel never contributes rules: a rule body written into one
//! is a row for one tick, and no read derives through it.

use std::collections::HashMap;
use std::sync::{Arc, LazyLock};

use dialog_corpus::selector::Constrained;
use dialog_corpus::{
    Cardinality, Change, Changes, DialogCorpusError, Entity, Fact, FactView, Relation, Selector,
    Statement, Update, Value,
};
use dialog_effects::branch::invalid_name;
use dialog_query::the;
use futures_util::TryStreamExt as _;
use parking_lot::RwLock;

#[cfg(test)]
use crate::repository::branch::legacy;
use crate::repository::source::Source;
use crate::{Channel, CommitError, Ephemeral, Revision};
use crate::{Erased, select_from_source};
use base58::ToBase58 as _;

// The declaration attributes are parsed once: every stack open asks
// for them.
static TYPE_ATTR: LazyLock<Relation> = LazyLock::new(|| the!("dialog.layer/type").into());
static BRANCH_ATTR: LazyLock<Relation> = LazyLock::new(|| the!("dialog.layer/branch").into());
// The revision attributes are read on every dispatch through a stack.
static REVISION_ATTR: LazyLock<Relation> = LazyLock::new(|| the!("dialog.layer/revision").into());
static BRANCH_REVISION_ATTR: LazyLock<Relation> =
    LazyLock::new(|| the!("dialog.branch/revision").into());
static BRANCH_TREE_ATTR: LazyLock<Relation> = LazyLock::new(|| the!("dialog.branch/tree").into());

pub use dialog_corpus::{MEMORY, memory_layer};

/// The name of the layer every stack mints: in memory, the stack's
/// own, gone when the stack is. `session:<name>` names a session layer.
pub const SESSION: &str = "session:";
/// The name of the loopback: where a command lands, for one tick.
/// `channel:<name>` names a channel.
pub const CHANNEL: &str = "channel:";

/// The type entity of a durable layer, [`LayerType::Branch`].
const BRANCH_TYPE: &str = "branch:";

// The layer entities are parsed once: a read asks for them per line it
// reads, a commit per head it writes.
static SESSION_LAYER: LazyLock<Entity> =
    LazyLock::new(|| SESSION.parse().expect("a bare scheme is an entity"));
static CHANNEL_LAYER: LazyLock<Entity> =
    LazyLock::new(|| CHANNEL.parse().expect("a bare scheme is an entity"));
static BRANCH_TYPE_ENTITY: LazyLock<Entity> =
    LazyLock::new(|| BRANCH_TYPE.parse().expect("a bare scheme is an entity"));

/// The entity of the stack's own layer, [`SESSION`].
pub fn session_layer() -> Entity {
    SESSION_LAYER.clone()
}

/// The entity of the loopback, [`CHANNEL`].
pub fn channel_layer() -> Entity {
    CHANNEL_LAYER.clone()
}

/// What a layer is, by the scheme of its name (see the
/// [module docs](self)). A name of any other scheme is no layer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Scheme {
    /// [`MEMORY`], the primary, or `memory:<name>`, a durable layer.
    Memory,
    /// [`SESSION`], the stack's own layer, or `session:<name>`.
    Session,
    /// [`CHANNEL`], the loopback, or `channel:<name>`.
    Channel,
}

impl Scheme {
    /// The scheme `layer` is named under, or `None` for a name that is no
    /// layer.
    pub(crate) fn of(layer: &Entity) -> Option<Self> {
        let text = layer.as_str();
        if text.starts_with(MEMORY) {
            Some(Scheme::Memory)
        } else if text.starts_with(SESSION) {
            Some(Scheme::Session)
        } else if text.starts_with(CHANNEL) {
            Some(Scheme::Channel)
        } else {
            None
        }
    }
}

/// Whether `layer` names a layer at all: one under [`MEMORY`],
/// [`SESSION`] or [`CHANNEL`].
pub(crate) fn is_layer(layer: &Entity) -> bool {
    Scheme::of(layer).is_some()
}

/// Whether `layer` names a channel: [`CHANNEL`] or `channel:<name>`.
pub(crate) fn is_channel(layer: &Entity) -> bool {
    Scheme::of(layer) == Some(Scheme::Channel)
}

/// Whether `layer` names a session layer: [`SESSION`] or
/// `session:<name>`.
pub(crate) fn is_session(layer: &Entity) -> bool {
    Scheme::of(layer) == Some(Scheme::Session)
}

/// The `dialog.layer/type` declaration attribute: of a durable layer's
/// entity, its [`LayerType`], as the bare-scheme entity naming it.
pub fn layer_type_attr() -> Relation {
    TYPE_ATTR.clone()
}

/// The `dialog.layer/branch` attribute: of [`MEMORY`], the entity of the
/// primary's branch, the one the meta branch derives from
/// `(replica, name)` ([`schema::Branch`](crate::schema::Branch)), as a
/// stack writes it into [`SESSION`] when it opens. A durable layer has no
/// branch, and no such fact.
pub fn layer_branch_attr() -> Relation {
    BRANCH_ATTR.clone()
}

/// The `dialog.layer/revision` attribute: of a memory layer's entity
/// ([`SESSION`] or a session layer) or a channel's ([`CHANNEL`] or
/// another), the revision the layer stands at, as text: the base58
/// hash of a memory layer's instant chain, or of the sequence of the
/// last tick that landed in a channel ([`Channel::revision`](crate::Channel::revision)).
/// A stack holds one row of it per memory layer and channel in
/// [`SESSION`], rewritten by the dispatch, or the sync, after which the
/// layer stands somewhere else. A durable layer's revision is the meta
/// branch's `dialog.branch/revision` of the layer's entity in the
/// primary instead, which names the revision entity; neither an
/// [`Ephemeral`]'s chain nor a channel's revision has an entity form
/// yet, so they stay text.
pub fn revision_attr() -> Relation {
    REVISION_ATTR.clone()
}

/// The meta branch's `dialog.branch/revision` attribute: of a branch
/// entity, the entity of the revision it stands at
/// ([`Revision::entity`]). The primary's row of it is read in
/// [`SESSION`] from the branch metadata, the only row of that cell (a
/// stack records none beside it); a durable layer's is a pointer fact in
/// the primary, of the layer's entity.
pub(crate) fn branch_revision_attr() -> Relation {
    BRANCH_REVISION_ATTR.clone()
}

/// The meta branch's `dialog.branch/tree` attribute: of a durable
/// layer's entity, in the primary, the tree hash of the revision its
/// `dialog.branch/revision` names, in base58.
pub(crate) fn branch_tree_attr() -> Relation {
    BRANCH_TREE_ATTR.clone()
}

/// The revision a branch stands at, as its `dialog.branch/revision` row
/// and a durable layer's pointer fact carry it: the revision's entity.
pub(crate) fn revision_entity(revision: &Revision) -> Value {
    // A test committing as an older release names it as that release did.
    #[cfg(test)]
    if legacy::writing() {
        return Value::Entity(revision.version().legacy_entity());
    }
    Value::Entity(revision.entity())
}

/// One row a stack records in its own layer: of `of`, under `the`,
/// `is`.
type Row = (Entity, Relation, Value);

/// The revision every layer of a stack holds a row for stands at: of
/// the primary, `branch`'s `dialog.branch/revision`, the entity of
/// `primary`'s revision (none for a primary with no revision), which the
/// stack keeps as its [`Observed`] mark and the metadata carries as the
/// row; of each
/// of `memories` the `dialog.layer/revision` hash of its instant chain;
/// of each of `channels`, [`CHANNEL`] among them, the
/// `dialog.layer/revision` hash of the sequence of its last tick; and of
/// [`SESSION`], `own`, the hash of its chain as it stood before the
/// records that followed its last change ([`Ephemeral::settled`]), so
/// that recording the revisions is not itself a move of the stack's own
/// layer. A memory layer's and a channel's hash is base58 text: neither
/// revision has an entity form yet. A durable layer has no row: the
/// primary's pointer fact of it is the record.
fn revisions(
    branch: &Entity,
    primary: Option<&Revision>,
    memories: &[(Entity, Ephemeral)],
    channels: &[Channel],
    own: &Ephemeral,
) -> Vec<Row> {
    let chain = |memory: &Ephemeral| Value::String(memory.revision().hash.as_bytes().to_base58());
    let session = session_layer();
    let mut rows = Vec::with_capacity(memories.len() + channels.len() + 2);
    if let Some(revision) = primary {
        rows.push((
            branch.clone(),
            branch_revision_attr(),
            revision_entity(revision),
        ));
    }
    for (layer, memory) in memories {
        if *layer != session {
            rows.push((layer.clone(), revision_attr(), chain(memory)));
        }
    }
    for channel in channels {
        rows.push((
            channel.entity().clone(),
            revision_attr(),
            Value::String(channel.revision().as_bytes().to_base58()),
        ));
    }
    rows.push((
        session,
        revision_attr(),
        Value::String(own.settled().as_bytes().to_base58()),
    ));
    rows
}

/// The revision a stack last recorded its primary at, as the entity
/// its `dialog.branch/revision` row names: what `session:` read for the
/// primary's cell then. The stack writes no row of that cell into its
/// own store: the branch metadata it reads as `session:` carries one, of
/// the revision the read's head stands at, and two rows of one cell
/// would read two values between a head move and the dispatch after it.
/// What the stack keeps instead is this mark, which a dispatch diffs the
/// head against to find whether the primary moved. Shared by every clone
/// of a stack.
#[derive(Debug, Clone, Default)]
pub(crate) struct Observed(Arc<RwLock<Option<Entity>>>);

impl Observed {
    /// A mark at `at`, the entity of a revision, or at none.
    pub(crate) fn new(at: Option<Entity>) -> Self {
        Self(Arc::new(RwLock::new(at)))
    }

    /// The revision entity the mark stands at.
    pub(crate) fn get(&self) -> Option<Entity> {
        self.0.read().clone()
    }

    /// Move the mark to `at`.
    pub(crate) fn set(&self, at: Option<Entity>) {
        *self.0.write() = at;
    }
}

/// What a stack records of its layers' revisions, and where: the
/// primary's branch entity, the primary's revision and the mark of where
/// the stack last saw it, the memory layers, the channels and the
/// stack's own layer (see [`revisions`]).
pub(crate) struct Recorded<'a> {
    /// The primary's branch entity.
    pub(crate) branch: &'a Entity,
    /// The revision the primary stands at, if any.
    pub(crate) primary: Option<&'a Revision>,
    /// Where the stack last recorded the primary (see [`Observed`]).
    pub(crate) observed: &'a Observed,
    /// The memory layers the stack holds, by name.
    pub(crate) memories: &'a [(Entity, Ephemeral)],
    /// The channels, the loopback, [`CHANNEL`], among them.
    pub(crate) channels: &'a [Channel],
    /// The stack's own layer, [`SESSION`].
    pub(crate) own: &'a Ephemeral,
}

impl Recorded<'_> {
    /// Whether the row of `of` under `the` is the primary's
    /// `dialog.branch/revision`, which the stack keeps as its
    /// [`Observed`] mark rather than as a row of its own.
    fn is_primary(&self, of: &Entity, the: &Relation) -> bool {
        of == self.branch && *the == branch_revision_attr()
    }

    /// The rows whose revision moved since the stack last recorded
    /// them: each row (see [`revisions`]) whose value as it stands now is
    /// not the one recorded of its cell, with the values recorded of it.
    /// A memory layer's and a channel's row is recorded in the own layer;
    /// the primary's is the [`Observed`] mark, the value `session:` read
    /// of its cell from the branch metadata when the stack last recorded
    /// it. A row nothing recorded yet has moved. What both the recording
    /// ([`rows`](Self::rows)) and the stimulus
    /// ([`stimulus`](Self::stimulus)) of a dispatch are made of.
    fn moved(&self) -> Vec<(Row, Vec<Value>)> {
        let observed = self.observed.get();
        revisions(
            self.branch,
            self.primary,
            self.memories,
            self.channels,
            self.own,
        )
        .into_iter()
        .filter_map(|(of, the, is)| {
            let recorded: Vec<Value> = if self.is_primary(&of, &the) {
                observed.clone().map(Value::Entity).into_iter().collect()
            } else {
                self.own
                    .scan(&Selector::new().the(the.clone()).of(of.clone()))
                    .into_iter()
                    .map(|fact| fact.is)
                    .collect()
            };
            if recorded.contains(&is) {
                None
            } else {
                Some(((of, the, is), recorded))
            }
        })
        .collect()
    }

    /// Whether any layer stands somewhere other than the stack last
    /// recorded it, the primary among them.
    pub(crate) fn any_moved(&self) -> bool {
        !self.moved().is_empty()
    }

    /// The revision rows of the own layer that moved since it last
    /// recorded them (see [`moved`](Self::moved)), each under `last`,
    /// bound for no layer: what a stack records in its own layer once a
    /// dispatch has published, and when it opens. The primary's row is
    /// not among them: the metadata carries it. Empty when no such layer
    /// moved, so the recording mints no instant.
    pub(crate) fn rows(&self) -> Changes {
        self.rows_of(|_| true)
    }

    /// [`rows`](Self::rows), of the layers `keep` holds alone.
    pub(crate) fn rows_of(&self, keep: impl Fn(&Entity) -> bool) -> Changes {
        let mut rows = Changes::new();
        for ((of, the, is), _) in self.moved() {
            if !self.is_primary(&of, &the) && keep(&of) {
                rows.associate(the, of, is, Cardinality::One);
            }
        }
        rows
    }

    /// Record where every layer stands: write [`rows`](Self::rows) into
    /// the own layer as a record ([`Ephemeral::record`]), and move the
    /// [`Observed`] mark to the primary's revision.
    pub(crate) fn record(&self) -> Result<(), DialogCorpusError> {
        self.own.record(self.rows())?;
        self.observed.set(self.primary.map(Revision::entity));
        Ok(())
    }

    /// The change in the revision rows since the stack last recorded
    /// them (see [`moved`](Self::moved)): for each that moved, the
    /// retraction of the value recorded of it and the row as it stands
    /// now. What a dispatch through a stack takes as stimulus, so a rule
    /// premised on a layer's revision fires when the layer moved outside
    /// a dispatch. The retraction matters: the recorded row stands in
    /// `session:` above the dispatch's own rows, and would be elected
    /// over the new one. The primary's row moves so too, from the
    /// revision the stack last recorded it at to the one the dispatch
    /// began at, which is what the metadata reads of the cell during the
    /// dispatch.
    pub(crate) fn stimulus(&self) -> Changes {
        let mut rows = Changes::new();
        for ((of, the, is), recorded) in self.moved() {
            for value in recorded {
                rows.dissociate(the.clone(), of.clone(), value);
            }
            rows.associate(the, of, is, Cardinality::One);
        }
        rows
    }

    /// What the stack writes into its own layer about the primary when
    /// it opens: [`MEMORY`]'s branch, `branch`. Left out when the own
    /// layer already holds it, so a stack restored from a backup
    /// ([`OpenStack::restore`](crate::OpenStack::restore)) writes it not
    /// again. No layer is declared: a layer's name says what it is.
    pub(crate) fn implied(&self) -> Changes {
        let (of, the, is) = (
            memory_layer(),
            layer_branch_attr(),
            Value::Entity(self.branch.clone()),
        );
        let mut implied = Changes::new();
        let selector = Selector::new()
            .the(the.clone())
            .of(of.clone())
            .is(is.clone());
        if self.own.scan(&selector).is_empty() {
            implied.associate(the, of, is, Cardinality::One);
        }
        implied
    }
}

/// Take the writes into [`CHANNEL`] out of `changes`, as a batch bound
/// for no layer: what a dispatch carries as the next tick's stimulus
/// rather than writing anywhere. The writes into every other layer stay.
pub(crate) fn take_dispatched(changes: &mut Changes) -> Changes {
    let mut dispatched = Changes::new();
    if !changes.has_shares() {
        return dispatched;
    }
    let loopback = channel_layer();
    for (layer, share) in changes.take_shares() {
        if layer == loopback {
            dispatched.merge(share);
        } else {
            changes.merge(share.into_layer(layer));
        }
    }
    dispatched
}

/// What a declared layer a stack builds from the primary's schema is:
/// its `dialog.layer/type`, a bare-scheme entity. A durable layer is the
/// only one declared: a session layer and a channel are what their name
/// says, and need no declaration.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum LayerType {
    /// `branch:`, a durable layer, `memory:<name>`: a tree the primary
    /// points at. It has no head and no branch of its own: the layer is
    /// at the tree the primary's `dialog.branch/revision` and
    /// `dialog.branch/tree` of the layer's entity name, and is empty
    /// while the primary names none. A stack reads that tree as a line
    /// stamped with the layer's name, and a dispatch that writes into
    /// the layer builds its next tree and names it in the same commit of
    /// the primary, so the primary's compare-and-swap is the layer's
    /// too. No memory cell holds its rows.
    /// [`Stack::sync`](crate::Stack::sync) carries the pointed trees with
    /// the primary: a pull downloads them before the primary moves, and
    /// a push uploads them before the primary's head.
    Branch,
}

impl LayerType {
    /// The bare-scheme entity a `dialog.layer/type` fact carries for
    /// this type: `branch:`.
    pub fn entity(&self) -> Entity {
        match self {
            LayerType::Branch => BRANCH_TYPE_ENTITY.clone(),
        }
    }

    fn value(&self) -> Value {
        Value::Entity(self.entity())
    }
}

/// What an earlier release declared a layer as, with a
/// `dialog.layer/type` of `session:` or `channel:`. Those declarations
/// declare nothing now: a session layer and a channel are what their
/// name says.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum LegacyType {
    /// Declared `session:`, a session layer.
    Session,
    /// Declared `channel:`, a channel.
    Channel,
}

impl LegacyType {
    /// The legacy type a `dialog.layer/type` value names, if it names one.
    pub(crate) fn of(value: &Value) -> Option<Self> {
        match value {
            Value::Entity(kind) if *kind == *SESSION_LAYER => Some(LegacyType::Session),
            Value::Entity(kind) if *kind == *CHANNEL_LAYER => Some(LegacyType::Channel),
            _ => None,
        }
    }

    /// The scheme a layer of this type is named under now.
    fn scheme(self) -> Scheme {
        match self {
            LegacyType::Session => Scheme::Session,
            LegacyType::Channel => Scheme::Channel,
        }
    }
}

/// A layer an earlier release declared a session layer or a channel
/// under a name whose scheme does not say that type, such as `mail:box`
/// declared `channel:`. Nothing opens it as what it was declared: its
/// name alone says what it is now, a durable layer under `memory:`, a
/// session layer under `session:`, a channel under `channel:`, and no
/// layer under any other scheme. [`Stack::legacy_layers`](crate::Stack::legacy_layers)
/// lists those a stack's schema declares, and
/// [`Stack::dropped_layers`](crate::Stack::dropped_layers) those a
/// restore dropped from a backup.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct LegacyLayer {
    /// The layer's name.
    pub layer: Entity,
    /// What the earlier release declared it as.
    pub declared: LegacyType,
}

impl LegacyLayer {
    /// The legacy layer a `dialog.layer/type` row of `layer` with `value`
    /// declares, if it declares one whose name is outside its type's
    /// scheme.
    pub(crate) fn declared(layer: &Entity, value: &Value) -> Option<Self> {
        let declared = LegacyType::of(value)?;
        (Scheme::of(layer) != Some(declared.scheme())).then(|| LegacyLayer {
            layer: layer.clone(),
            declared,
        })
    }
}

/// Read a `dialog.layer/type` value as a layer type: `None` for the
/// `session:` and `channel:` an earlier release declared those layers
/// with, which declare nothing now, and any other value fails the open.
fn scheme(layer: &Entity, value: &Value) -> Result<Option<LayerType>, CommitError> {
    match value {
        Value::Entity(kind) if *kind == *BRANCH_TYPE_ENTITY => Ok(Some(LayerType::Branch)),
        _ if LegacyType::of(value).is_some() => Ok(None),
        _ => Err(CommitError::InvalidPlacement {
            attribute: format!("dialog.layer/type of {layer}"),
            value: format!("{value:?}"),
        }),
    }
}

/// [`Statement`] declaring a durable layer beside the primary: `layer`
/// is the entity a descriptor's `in:` names, `memory:<name>`, and `kind`
/// what it is. A stack opened on the primary builds the layer from this.
/// Asserting it writes the layer's `dialog.layer/type`, under `last`.
///
/// ```no_run
/// # use dialog_repository::{Branch, LayerDeclaration, LayerType};
/// # fn main() -> anyhow::Result<()> {
/// # let branch: Branch = todo!();
/// let notes: dialog_corpus::Entity = "memory:notes".parse()?;
/// let tx = branch
///     .transaction()
///     .assert(LayerDeclaration::new(notes, LayerType::Branch));
/// # let _ = tx;
/// # Ok(())
/// # }
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LayerDeclaration {
    /// The layer.
    pub layer: Entity,
    /// What it is.
    pub kind: LayerType,
}

impl LayerDeclaration {
    /// Declare `layer` as a `kind` layer.
    pub fn new(layer: Entity, kind: LayerType) -> Self {
        Self { layer, kind }
    }
}

impl Statement for LayerDeclaration {
    fn assert(self, update: &mut impl Update) {
        update.associate(
            layer_type_attr(),
            self.layer,
            self.kind.value(),
            Cardinality::One,
        );
    }

    fn retract(self, update: &mut impl Update) {
        update.dissociate(layer_type_attr(), self.layer, self.kind.value());
    }
}

/// [`Statement`] recording, in the primary, where a durable layer
/// stands: its pointer facts, the `dialog.branch/revision` of the
/// layer's entity, naming the revision entity, and beside it its
/// `dialog.branch/tree`, the revision's tree in base58, both under
/// `last`, bound for no layer, so they land in the primary. A dispatch
/// that moves a durable layer writes them; so does
/// [`Stack::sync`](crate::Stack::sync) when it merges what a pull
/// brought.
pub(crate) struct Pointer<'a> {
    /// The layer's entity.
    pub(crate) layer: &'a Entity,
    /// The revision it stands at.
    pub(crate) revision: &'a Revision,
}

impl Pointer<'_> {
    /// The two cells and the values this pointer writes into them.
    fn facts(&self) -> [(Relation, Value); 2] {
        [
            (branch_revision_attr(), revision_entity(self.revision)),
            (branch_tree_attr(), tree_value(&self.revision.tree)),
        ]
    }
}

impl Statement for Pointer<'_> {
    fn assert(self, update: &mut impl Update) {
        for (the, is) in self.facts() {
            update.associate(the, self.layer.clone(), is, Cardinality::One);
        }
    }

    fn retract(self, update: &mut impl Update) {
        for (the, is) in self.facts() {
            update.dissociate(the, self.layer.clone(), is);
        }
    }
}

/// A tree as a durable layer's `dialog.branch/tree` fact carries it:
/// its hash in base58, as the meta branch renders a branch's tree.
pub(crate) fn tree_value(tree: &crate::TreeReference) -> Value {
    Value::String(tree.hash().to_base58())
}

/// Check that `layer`, declared durable, is named `memory:<name>`: a
/// layer declared durable under any other name, or with a name that is
/// not a branch name, fails the open. The name is the layer's alone; no
/// branch is opened for it.
pub(crate) fn durable_name(layer: &Entity) -> Result<(), CommitError> {
    let text = layer.to_string();
    let name = text.strip_prefix(MEMORY).unwrap_or_default();
    if name.is_empty() || invalid_name(name).is_some() {
        return Err(CommitError::InvalidPlacement {
            attribute: format!("dialog.layer/type of {layer}"),
            value: "branch: names a layer memory:<name>".into(),
        });
    }
    Ok(())
}

/// The durable layers among `types`, the `dialog.layer/type` facts one
/// place holds, with each legacy layer among them added to `legacy`.
fn declarations(
    types: impl IntoIterator<Item = Fact>,
    legacy: &mut Vec<LegacyLayer>,
) -> Result<Vec<Entity>, CommitError> {
    let mut declared = Vec::new();
    for fact in types {
        if scheme(&fact.of, &fact.is)?.is_some() {
            declared.push(fact.of);
        } else if let Some(layer) = LegacyLayer::declared(&fact.of, &fact.is)
            && !legacy.contains(&layer)
        {
            legacy.push(layer);
        }
    }
    Ok(declared)
}

/// The durable layers declared for a stack: the primary's committed
/// declarations, with the ones its session store holds and the ones the
/// stack was opened with laid over, and the legacy layers any declares.
#[derive(Debug, Default)]
pub(crate) struct Layers {
    committed: Vec<Entity>,
    declared: Vec<Entity>,
    retracted: Vec<Entity>,
    legacy: Vec<LegacyLayer>,
}

impl Layers {
    /// Resolve the durable layers declared over `primary`, pinned: its
    /// committed declarations, then those its session store holds, then
    /// `held`, what the stack was opened declaring
    /// ([`OpenStack::declare`](crate::OpenStack::declare)), whose
    /// retraction of a durable layer's declaration undeclares it.
    pub(crate) async fn resolve(
        primary: &Source,
        held: &Changes,
        env: &Erased,
    ) -> Result<Self, CommitError> {
        let mut layers = Layers::default();
        if primary.revision().is_some() {
            let types = committed(primary, Selector::new().the(layer_type_attr()), env).await?;
            layers.committed = declarations(types, &mut layers.legacy)?;
        }
        // A declaration held in the primary's session store is this
        // process's own: it never reaches the tree or a peer.
        let overlay = primary.overlay();
        layers.declared = declarations(
            overlay.scan(&Selector::new().the(layer_type_attr())),
            &mut layers.legacy,
        )?;
        layers.lay(held)?;
        layers.legacy.sort_by_key(|legacy| legacy.layer.to_string());
        Ok(layers)
    }

    /// Lay the declarations of `changes` over what is resolved so far:
    /// an assertion declares its durable layer, and a retraction of one
    /// undeclares the layer wherever it was declared. A declaration of
    /// the `session:` or `channel:` type an earlier release wrote
    /// declares nothing, as it does in the primary.
    fn lay(&mut self, changes: &Changes) -> Result<(), CommitError> {
        let type_attr = layer_type_attr();
        for (entity, the, change) in changes.iter() {
            if *the != type_attr {
                continue;
            }
            let (Change::Assert(value, _) | Change::Retract(value)) = change;
            if scheme(entity, value)?.is_none() {
                if let Some(layer) = LegacyLayer::declared(entity, value)
                    && !self.legacy.contains(&layer)
                {
                    self.legacy.push(layer);
                }
                continue;
            }
            match change {
                Change::Retract(_) => {
                    self.declared.retain(|layer| layer != entity);
                    self.retracted.push(entity.clone());
                }
                Change::Assert(..) => {
                    self.retracted.retain(|layer| layer != entity);
                    self.declared.push(entity.clone());
                }
            }
        }
        Ok(())
    }

    /// The legacy layers declared, sorted by name.
    pub(crate) fn legacy(&self) -> &[LegacyLayer] {
        &self.legacy
    }

    /// Every durable layer declared, by name, sorted.
    pub(crate) fn layers(&self) -> Vec<Entity> {
        let mut layers: Vec<Entity> = self
            .committed
            .iter()
            .chain(&self.declared)
            .filter(|layer| !self.retracted.contains(layer))
            .cloned()
            .collect();
        layers.sort_by_key(ToString::to_string);
        layers.dedup();
        layers
    }
}

/// Collect the facts a selector matches on the primary's committed tree,
/// one for each cell: the claim that `last` elects, which every
/// declaration is written under.
async fn committed(
    primary: &Source,
    selector: Selector<Constrained>,
    env: &Erased,
) -> Result<Vec<Fact>, CommitError> {
    let views: Vec<FactView> = select_from_source(primary, env, selector)
        .await
        .map_err(|error| CommitError::Induction(format!("layer scan: {error}")))?
        .try_collect()
        .await
        .map_err(|error| CommitError::Induction(format!("layer scan: {error}")))?;
    elected(views).map_err(|error| CommitError::Induction(format!("layer scan: {error}")))
}

/// Of the claims of each cell among `views`, the one that `last` elects:
/// the one a read of the cell returns. A declaration is written under
/// `last`, but two replicas can each declare one, and a merge keeps both
/// claims in the cell. Every replica elects the same one. The cells keep
/// the order they are first met in.
pub(crate) fn elected(views: Vec<FactView>) -> Result<Vec<Fact>, DialogCorpusError> {
    let mut cells: Vec<FactView> = Vec::new();
    let mut index: HashMap<(Vec<u8>, Vec<u8>), usize> = HashMap::new();
    for view in views {
        let cell = (
            view.the_bytes()?.into_owned(),
            view.of_bytes()?.into_owned(),
        );
        match index.get(&cell) {
            Some(&at) => {
                let incumbent = cells[at].clone();
                cells[at] = incumbent.elect(view)?;
            }
            None => {
                index.insert(cell, cells.len());
                cells.push(view);
            }
        }
    }
    cells.iter().map(FactView::to_owned).collect()
}

#[cfg(test)]
mod tests {
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use super::*;

    /// The bare names parse as entities and render unchanged.
    #[dialog_common::test]
    fn it_names_the_layers_every_stack_has() {
        assert_eq!(memory_layer().to_string(), MEMORY);
        assert_eq!(session_layer().to_string(), SESSION);
        assert_eq!(channel_layer().to_string(), CHANNEL);
    }

    /// A layer's name says what it is by its scheme, bare or named; any
    /// other scheme, `control:` among them, names no layer.
    #[dialog_common::test]
    fn it_reads_what_a_layer_is_from_its_name() -> anyhow::Result<()> {
        for (name, scheme) in [
            ("memory:", Scheme::Memory),
            ("memory:notes", Scheme::Memory),
            ("session:", Scheme::Session),
            ("session:state", Scheme::Session),
            ("channel:", Scheme::Channel),
            ("channel:mail", Scheme::Channel),
        ] {
            let layer: Entity = name.parse()?;
            assert_eq!(Scheme::of(&layer), Some(scheme), "{name}");
            assert!(is_layer(&layer), "{name}");
        }
        for name in ["control:", "mail:box", "did:key:z6Mk", "sessions:x"] {
            let layer: Entity = name.parse()?;
            assert_eq!(Scheme::of(&layer), None, "{name}");
            assert!(!is_layer(&layer), "{name}");
        }
        Ok(())
    }

    /// The durable layer type names itself as the bare-scheme entity its
    /// `dialog.layer/type` fact carries, and that entity names it back;
    /// the `session:` and `channel:` an earlier release declared with
    /// declare nothing; any other value, the text a `dialog.layer/store`
    /// fact carried among them, is refused with `InvalidPlacement`.
    #[dialog_common::test]
    fn it_reads_back_every_layer_type_it_names() -> anyhow::Result<()> {
        let layer: Entity = "memory:notes".parse()?;
        assert_eq!(LayerType::Branch.entity().to_string(), "branch:");
        assert_eq!(
            scheme(&layer, &LayerType::Branch.value())?,
            Some(LayerType::Branch)
        );
        for legacy in ["session:", "channel:"] {
            assert_eq!(scheme(&layer, &Value::Entity(legacy.parse()?))?, None);
        }
        for refused in [
            Value::String("memory".into()),
            Value::String("session:".into()),
            Value::Entity("disk:".parse()?),
        ] {
            assert!(
                matches!(
                    scheme(&layer, &refused),
                    Err(CommitError::InvalidPlacement { .. })
                ),
                "{refused:?}"
            );
        }
        Ok(())
    }

    /// A declaration writes the layer's type and nothing else, under
    /// `last`; read back it declares the durable layer, and a fact an
    /// earlier release declared a session layer with declares nothing.
    #[dialog_common::test]
    fn it_resolves_what_a_declaration_writes() -> anyhow::Result<()> {
        let notes: Entity = "memory:notes".parse()?;
        let state: Entity = "session:state".parse()?;
        let mut changes = Changes::new();
        LayerDeclaration::new(notes.clone(), LayerType::Branch).assert(&mut changes);
        let facts: Vec<Fact> = changes
            .iter()
            .filter_map(|(of, the, change)| match change {
                Change::Assert(is, cardinality) if *cardinality == Cardinality::One => Some(Fact {
                    the: the.clone(),
                    of: of.clone(),
                    is: is.clone(),
                    cause: None,
                }),
                _ => None,
            })
            .collect();
        assert_eq!(facts.len(), 1, "{facts:?}");
        assert_eq!(facts[0].the, layer_type_attr());
        assert_eq!(facts[0].of, notes);
        assert_eq!(facts[0].is, Value::Entity("branch:".parse()?));
        let typed = |of: &str, is: &str| -> anyhow::Result<Fact> {
            Ok(Fact {
                the: layer_type_attr(),
                of: of.parse()?,
                is: Value::Entity(is.parse()?),
                cause: None,
            })
        };
        // A session layer and a channel declared under their own scheme
        // are what their name says; one declared under another name is a
        // legacy layer, reported with what it was declared.
        let legacy_facts = [
            typed(state.as_str(), "session:")?,
            typed("channel:x", "channel:")?,
            typed("tab:1", "session:")?,
            typed("mail:box", "channel:")?,
            typed("control:", "channel:")?,
            typed("channel:y", "session:")?,
        ];
        let mut legacy = Vec::new();
        assert_eq!(
            declarations(facts.into_iter().chain(legacy_facts), &mut legacy)?,
            vec![notes]
        );
        let reported: Vec<(String, LegacyType)> = legacy
            .iter()
            .map(|legacy| (legacy.layer.to_string(), legacy.declared))
            .collect();
        assert_eq!(
            reported,
            vec![
                ("tab:1".to_string(), LegacyType::Session),
                ("mail:box".to_string(), LegacyType::Channel),
                ("control:".to_string(), LegacyType::Channel),
                ("channel:y".to_string(), LegacyType::Session),
            ]
        );
        Ok(())
    }

    /// A durable layer is named `memory:<name>`; one declared under
    /// another store, or with no name after `memory:`, is refused with
    /// `InvalidPlacement`.
    #[dialog_common::test]
    fn it_names_a_durable_layer_under_memory() -> anyhow::Result<()> {
        durable_name(&"memory:notes".parse()?)?;
        for refused in ["session:notes", "memory:", "channel:notes"] {
            let refused: Entity = refused.parse()?;
            assert!(
                matches!(
                    durable_name(&refused),
                    Err(CommitError::InvalidPlacement { .. })
                ),
                "{refused}"
            );
        }
        Ok(())
    }

    /// Taking the writes into `channel:` out of a batch leaves the
    /// writes into the primary and into every other layer in it, a named
    /// channel's among them.
    #[dialog_common::test]
    fn it_takes_the_writes_into_the_loopback_out_of_a_batch() -> anyhow::Result<()> {
        let the: Relation = "cmd.ping/target".parse()?;
        let of: Entity = "cmd:1".parse()?;
        let state: Entity = "session:state".parse()?;
        let mail: Entity = "channel:mail".parse()?;
        let mut changes = Changes::new();
        changes.associate(
            the.clone(),
            of.clone(),
            Value::Boolean(true),
            Cardinality::Many,
        );
        changes.associate_in(
            channel_layer(),
            the.clone(),
            of.clone(),
            Value::Boolean(false),
            Cardinality::Many,
        );
        changes.associate_in(
            state.clone(),
            the.clone(),
            of.clone(),
            Value::UnsignedInt(1u32.into()),
            Cardinality::Many,
        );
        changes.associate_in(
            mail.clone(),
            the.clone(),
            of.clone(),
            Value::UnsignedInt(2u32.into()),
            Cardinality::Many,
        );
        let dispatched = take_dispatched(&mut changes);
        assert_eq!(dispatched.iter().count(), 1);
        assert!(!dispatched.has_shares());
        assert_eq!(changes.iter().count(), 1, "the primary's write stays");
        let mut layers: Vec<String> = changes
            .iter_in()
            .map(|(layer, ..)| layer.to_string())
            .collect();
        layers.sort();
        assert_eq!(
            layers,
            vec![mail.to_string(), state.to_string()],
            "the other layers' writes stay"
        );
        Ok(())
    }
}
