//! Tree-node inspection: pure readings of a search-tree node.
//!
//! Together these back the query engine's tree resolvers (`tree/node`,
//! `tree/span`, `tree/entry`, `tree/block`): a resolver asks the
//! evaluation environment for a node by its content hash, and the
//! functions here project the node's *logical model* out of it without
//! touching storage. Each reading comes in two forms: over a decoded
//! node ([`summary`], [`spans`], [`keys`], [`entries`],
//! [`blob_records`], [`manifest`]), which is what an environment hands
//! out and keeps, and over a block's bytes (`inspect_*`), which decodes
//! first.
//!
//! - a node is an index (a table of spans) or a segment (a run of
//!   entries), with a byte size, a scale estimate, and pending novelty;
//! - an index's spans each delegate a key range `[separator, until)` to
//!   a child, carry the ops buffered against that range, and exist as
//!   boundaries because the seam coin ranked their separator;
//! - a segment's entries are keys, each ranked by the leaf coin;
//! - every node embeds the format [`Manifest`] it was written under,
//!   making a bare hash a self-describing root.
//!
//! # Why this is sound under differential subscriptions
//!
//! A `Load` of a node is *idempotent*: a node block is content-addressed, so the
//! bytes behind a hash — and therefore every row projected from them —
//! can never change. A different tree is a different hash. This includes
//! buffered novelty: a node's hash covers the ops riding on it. Rows
//! derived through a `Load` are permanent; they can become unnecessary,
//! never wrong, so no invalidation machinery is required for them. The
//! only mutable fact in the domain is "what is the current root?", which
//! reaches queries as an ordinary tracked fact (`dialog.branch/tree`),
//! never through this command. Contrast a locality probe ("is this block
//! cached here?"): that answer changes without a commit, is *not*
//! idempotent, and must not be served through this module.

use crate::Blake3Hash;
use crate::tree::CorpusNode;
use dialog_search_tree::{Buffer, Distribution, Geometric, Hashed, Manifest, NoveltyOp, Rank};
use rkyv::deserialize;
use rkyv::rancor::Error as RkyvError;

use crate::key::varkey::{self, ValuePayload};
use crate::{
    ATTRIBUTE_KEY_TAG, AttributeKey, BLOB_KEY_TAG, BlobRecord, CONTEXT_KEY_LENGTH, CONTEXT_KEY_TAG,
    COVERAGE_KEY_TAG, Datum, DialogCorpusError, ENTITY_KEY_TAG, EntityKey, HISTORY_KEY_TAG, Key,
    KeyView, State, VALUE_KEY_TAG, Value, ValueDataType, ValueKey, decode_value,
};

/// The raw content hash a node's `Load` resolves: the same 32 bytes a
/// revision's tree reference and an index span's child hash carry.
pub type NodeReference = Blake3Hash;

/// Structural description of one persisted node.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NodeSummary {
    /// `"index"` for a table of spans, `"segment"` for a run of
    /// entries.
    pub kind: &'static str,
    /// Serialized block size in bytes (what a fetch pays for).
    pub size: u64,
    /// Span count for an index, entry count for a segment.
    pub count: u64,
    /// The node's [`Scale`](dialog_search_tree::Scale) code: a one-byte
    /// log-scale estimate of the subtree's entry count. Advisory — an
    /// upper bound that excludes ops still pending in novelty buffers.
    pub scale: u64,
    /// Buffered hitchhiker ops riding this node, summed over its spans
    /// (always 0 for a segment): the window into buffered-vs-canonical
    /// cost.
    pub novelty: u64,
}

/// One span of an index node: the key range the node delegates to one
/// child, with everything pending against it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SpanSummary {
    /// Position among the node's spans.
    pub at: u64,
    /// Content hash of the child node rooting the span's subtree.
    pub node: Blake3Hash,
    /// The span's lower bound: a front-coded prefix of its subtree's
    /// minimum leaf key. Empty for the leftmost span (reads as −∞).
    pub separator: Vec<u8>,
    /// The span's upper bound: the next span's separator. Empty for the
    /// last span (reads as +∞). Together with `separator` this makes
    /// each row a self-contained range `[separator, until)`.
    pub until: Vec<u8>,
    /// The subtree's advisory [`Scale`](dialog_search_tree::Scale)
    /// code.
    pub scale: u64,
    /// Seam rank of the separator under the node's embedded manifest:
    /// the level coin that made this boundary exist. 0 for the leftmost
    /// span (no boundary) and for separators past the manifest's
    /// `max_separator` (forced backstop seams).
    pub rank: Rank,
    /// Buffered hitchhiker ops pending against this span (0 when it
    /// carries no buffer). Covered by the node's hash, so as immutable
    /// as every other field.
    pub novelty: u64,
}

/// One entry of a segment node.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeySummary {
    /// The entry's variable-length index key bytes.
    pub key: Vec<u8>,
    /// The key's leaf-coin rank under the node's embedded manifest:
    /// what decides whether a leaf boundary forms after this entry.
    pub rank: Rank,
}

/// One entry of a segment node with its stored claim metadata — the
/// value side of the entry, where the fact content itself lives in the
/// key (see [`inspect_keys`] / `dialog/key-part`). This is what makes
/// the history and coverage regions legible: their entries' versions
/// and coverage ride here.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EntrySummary {
    /// Position within the segment, or among an index node's buffered
    /// operations.
    pub at: u64,
    /// For an operation an index node buffers, the position of the span
    /// it is buffered against. `None` for a segment's entry.
    pub span: Option<u64>,
    /// The entry's variable-length index key bytes.
    pub key: Vec<u8>,
    /// `"asserted"` for a stored datum, `"removed"` for a tombstone.
    pub state: &'static str,
    /// Whether the datum marks a retraction (a covering record in the
    /// history/coverage regions).
    pub retraction: bool,
    /// Origin half of the claim's version (32 bytes; empty when the
    /// write was unversioned).
    pub origin: Vec<u8>,
    /// Edition half of the claim's version (0 when unversioned).
    pub edition: u64,
    /// Bytes the entry's reserved slot holds (see [`Datum`]): 32 in a record
    /// that says which claims it takes out, 0 otherwise.
    pub reserved: u64,
    /// Extra claim versions collapsed into this entry (identical-value
    /// claims from other writers standing at the same key).
    pub collapsed: u64,
    /// Versions a covering record supersedes.
    pub supersedes: u64,
    /// The spilled value's 32-byte block reference, when the key's
    /// value spilled past the manifest's inline threshold.
    pub spill: Option<Blake3Hash>,
}

/// One blob-index entry of a segment node: the content-derived
/// metadata the tree stores about a referenced blob. The blob's bytes
/// themselves live in the blob store, not the tree.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BlobEntrySummary {
    /// Position within the segment.
    pub at: u64,
    /// The referenced blob's 32-byte content hash, from the key.
    pub blob: Vec<u8>,
    /// The record's encoding version.
    pub version: u64,
    /// Total size of the blob in bytes.
    pub size: u64,
}

/// The format manifest a node embeds, field for field (see
/// [`Manifest`]). Every node carries one, so a bare node hash is a
/// self-describing root and mixed-format trees are visible per node.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ManifestSummary {
    /// Node layout version; pins how the rest of the node is interpreted
    /// (1 for the legacy untagged layout, 2 for the tagged layout).
    pub version: u64,
    /// Branching parameter `n`; expected fanout is `2^n`.
    pub fanout_n: u64,
    /// Keys longer than this never become boundaries.
    pub max_separator: u64,
    /// Values longer than this spill to the block store.
    pub inline_n: u64,
    /// Leading raw value bytes a spilled value's key keeps as prefix.
    pub spill_prefix: u64,
    /// Leaf-run weight cap; 0 disables it.
    pub max_segment: u64,
    /// Hard frame-weight ceiling as a multiple of `max_segment`; 0
    /// disables it.
    pub frame_ceiling_factor: u64,
    /// Which candidate seam a forced cut anchors at (0 = rendezvous,
    /// 1 = hybrid).
    pub anchor_selector: u64,
    /// Weight charged per leaf entry beyond its key and value bytes.
    pub entry_overhead: u64,
    /// Weight the per-key cut floor charges beyond a key's bytes.
    pub key_overhead: u64,
    /// Weight charged per index link beyond its separator and child hash.
    pub link_overhead: u64,
}

/// Decode the node behind `bytes` into its [`NodeSummary`].
pub fn inspect_node(bytes: Vec<u8>) -> Result<NodeSummary, DialogCorpusError> {
    summary(&CorpusNode::try_from(Buffer::from(bytes))?)
}

/// What `node` is: its kind, the size of its block, and its counts.
///
/// This and the functions beside it read a node already decoded, which
/// is what an environment's node layer hands out and keeps
/// ([`nodes::Read`](dialog_search_tree::nodes::Read)): a reader that asks
/// for several parts of one node decodes it once. The `inspect_*`
/// functions are the same readings for a caller holding only bytes.
pub fn summary(node: &CorpusNode) -> Result<NodeSummary, DialogCorpusError> {
    let size = node.buffer()?.as_ref().len() as u64;
    let scale = node.scale().as_u8() as u64;

    Ok(match node.as_index() {
        Ok(index) => NodeSummary {
            kind: "index",
            size,
            count: index.len() as u64,
            scale,
            novelty: index.novelty_len() as u64,
        },
        Err(_) => {
            let segment = node.as_segment()?;
            NodeSummary {
                kind: "segment",
                size,
                count: segment.len() as u64,
                scale,
                novelty: 0,
            }
        }
    })
}

/// Decode the index node behind `bytes` into one [`SpanSummary`] per
/// span, in key order. A segment has no spans and yields an empty
/// vector (not an error — queries union over mixed levels).
pub fn inspect_spans(bytes: Vec<u8>) -> Result<Vec<SpanSummary>, DialogCorpusError> {
    spans(&CorpusNode::try_from(Buffer::from(bytes))?)
}

/// One [`SpanSummary`] per span of the index node `node`, in key order;
/// none for a segment.
pub fn spans(node: &CorpusNode) -> Result<Vec<SpanSummary>, DialogCorpusError> {
    let Ok(index) = node.as_index() else {
        return Ok(Vec::new());
    };
    let manifest = node.manifest()?;

    let mut spans = Vec::with_capacity(index.len());
    for at in 0..index.len() {
        let separator = index.separator(at)?;
        // The span's upper bound is the NEXT span's separator; the last
        // span is unbounded above (empty = +∞).
        let until = if at + 1 < index.len() {
            index.separator(at + 1)?
        } else {
            Vec::new()
        };
        let rank = if separator.is_empty() {
            0
        } else {
            Geometric::seam_rank(Hashed::from(&separator), &manifest)
        };
        spans.push(SpanSummary {
            at: at as u64,
            node: *index.hash_at(at)?.as_bytes(),
            separator,
            until,
            scale: index.scale_at(at)?.as_u8() as u64,
            rank,
            novelty: index
                .buffer_for(at)
                .map(|buffer| buffer.count() as u64)
                .unwrap_or(0),
        });
    }
    Ok(spans)
}

/// Decode the segment node behind `bytes` into one [`KeySummary`] per
/// entry, in entry order. An index node has no entries and yields an
/// empty vector.
pub fn inspect_keys(bytes: Vec<u8>) -> Result<Vec<KeySummary>, DialogCorpusError> {
    keys(&CorpusNode::try_from(Buffer::from(bytes))?)
}

/// One [`KeySummary`] per entry of the segment node `node`, in entry
/// order; none for an index.
pub fn keys(node: &CorpusNode) -> Result<Vec<KeySummary>, DialogCorpusError> {
    if node.as_index().is_ok() {
        return Ok(Vec::new());
    }
    let manifest = node.manifest()?;
    let segment = node.as_segment()?;
    let mut keys = Vec::with_capacity(segment.len());
    let mut cursor = segment.keys::<Key>()?;
    while let Some((_, key)) = cursor.next_key()? {
        let key = key.to_vec();
        let rank = Geometric::rank(Hashed::from(&key), &manifest);
        keys.push(KeySummary { key, rank });
    }
    Ok(keys)
}

/// Decode the node behind `bytes` into one [`EntrySummary`] per entry,
/// in entry order — the claim-metadata (value) side of each entry; see
/// [`entries`]. Blob-index entries carry no claim metadata and surface
/// through [`inspect_blob_records`] instead; they still appear here
/// (with empty metadata) so counts line up.
pub fn inspect_entries(bytes: Vec<u8>) -> Result<Vec<EntrySummary>, DialogCorpusError> {
    entries(&CorpusNode::try_from(Buffer::from(bytes))?)
}

/// One [`EntrySummary`] per entry of the segment node `node`, in entry
/// order. For an index node, one per operation it buffers, in span
/// order and within a span in buffer order, each naming its span: the
/// writes headed for a subtree that are not written down in it yet.
pub fn entries(node: &CorpusNode) -> Result<Vec<EntrySummary>, DialogCorpusError> {
    if let Ok(index) = node.as_index() {
        let mut entries = Vec::with_capacity(index.novelty_len());
        for buffer in index.buffers() {
            let span = u64::from(buffer.child());
            let mut cursor = buffer.keys::<Key>()?;
            let mut op = 0;
            while let Some((_, key)) = cursor.next_key()? {
                let state = match buffer.op_at(op)? {
                    NoveltyOp::Assert(state) => state,
                    // A buffered retraction removes the key, as a
                    // tombstone in a segment does.
                    NoveltyOp::Retract => State::Removed,
                };
                op += 1;
                let at = entries.len() as u64;
                entries.push(entry(at, Some(span), key.to_vec(), state));
            }
        }
        return Ok(entries);
    }
    let segment = node.as_segment()?;
    let mut entries = Vec::with_capacity(segment.len());
    let mut cursor = segment.keys::<Key>()?;
    while let Some((at, key)) = cursor.next_key()? {
        let state: State<Datum> = deserialize::<State<Datum>, RkyvError>(segment.value_at(at)?)
            .map_err(|error| DialogCorpusError::Tree(format!("entry decode: {error}")))?;
        entries.push(entry(at as u64, None, key.to_vec(), state));
    }
    Ok(entries)
}

/// The summary of one entry, stored or buffered.
fn entry(at: u64, span: Option<u64>, key: Vec<u8>, state: State<Datum>) -> EntrySummary {
    // Lenient spill detection: only fact-shaped keys carry a value
    // payload; anything that does not parse is simply not spilled. A
    // coverage key carries a hash of the covered value in the spilled form
    // whatever the value's size, to match claims by it; no value is stored
    // under it, so it spills nothing.
    let spill = varkey::parse_key(&key)
        .filter(|parts| parts.tag != COVERAGE_KEY_TAG)
        .and_then(|parts| match parts.value {
            ValuePayload::Spilled { hash, .. } => Blake3Hash::try_from(hash.as_slice()).ok(),
            ValuePayload::Inline(_) => None,
        });
    match state {
        State::Added(datum) => EntrySummary {
            at,
            span,
            key,
            state: "asserted",
            retraction: datum.retraction,
            origin: datum
                .version
                .as_ref()
                .map(|version| version.origin.0.to_vec())
                .unwrap_or_default(),
            edition: datum
                .version
                .as_ref()
                .map(|version| version.edition.value())
                .unwrap_or_default(),
            reserved: if datum.has_reserved() { 32 } else { 0 },
            collapsed: datum.collapsed.len() as u64,
            supersedes: datum.supersedes.len() as u64,
            spill,
        },
        State::Removed => EntrySummary {
            at,
            span,
            key,
            state: "removed",
            retraction: false,
            origin: Vec::new(),
            edition: 0,
            reserved: 0,
            collapsed: 0,
            supersedes: 0,
            spill,
        },
    }
}

/// Decode the segment node behind `bytes` into one [`BlobEntrySummary`]
/// per blob-index entry. Non-blob entries (and index nodes) yield no
/// rows.
pub fn inspect_blob_records(bytes: Vec<u8>) -> Result<Vec<BlobEntrySummary>, DialogCorpusError> {
    blob_records(&CorpusNode::try_from(Buffer::from(bytes))?)
}

/// One [`BlobEntrySummary`] per blob-index entry of the segment node
/// `node`; none for an index.
pub fn blob_records(node: &CorpusNode) -> Result<Vec<BlobEntrySummary>, DialogCorpusError> {
    if node.as_index().is_ok() {
        return Ok(Vec::new());
    }
    let segment = node.as_segment()?;
    let mut records = Vec::new();
    let mut cursor = segment.keys::<Key>()?;
    while let Some((at, key)) = cursor.next_key()? {
        if key.first() != Some(&BLOB_KEY_TAG) {
            continue;
        }
        let state: State<Datum> = deserialize::<State<Datum>, RkyvError>(segment.value_at(at)?)
            .map_err(|error| DialogCorpusError::Tree(format!("entry decode: {error}")))?;
        if let Some(record) = BlobRecord::from_state(&state)? {
            records.push(BlobEntrySummary {
                at: at as u64,
                blob: key[1..].to_vec(),
                version: record.version as u64,
                size: record.size,
            });
        }
    }
    Ok(records)
}

/// Decode the manifest embedded in the node behind `bytes`.
pub fn inspect_manifest(bytes: Vec<u8>) -> Result<ManifestSummary, DialogCorpusError> {
    manifest(&CorpusNode::try_from(Buffer::from(bytes))?)
}

/// The manifest `node` embeds.
pub fn manifest(node: &CorpusNode) -> Result<ManifestSummary, DialogCorpusError> {
    let manifest: Manifest = node.manifest()?;
    Ok(ManifestSummary {
        version: node.layout_version(),
        fanout_n: manifest.fanout_n as u64,
        max_separator: manifest.max_separator as u64,
        inline_n: manifest.inline_n as u64,
        spill_prefix: manifest.spill_prefix as u64,
        max_segment: manifest.max_segment as u64,
        frame_ceiling_factor: manifest.frame_ceiling_factor as u64,
        anchor_selector: manifest.anchor_selector as u64,
        entry_overhead: manifest.entry_overhead as u64,
        key_overhead: manifest.key_overhead as u64,
        link_overhead: manifest.link_overhead as u64,
    })
}

/// One decoded component of an index key, in sort order. `kind` names
/// what the component is (and selects an inspector's color/glyph),
/// `text` is the human rendering, `bytes` the raw component bytes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeyComponent {
    /// What this component is: `index`, `entity`, `attribute`,
    /// `vtype`, `value`, `spill`, `origin`, `edition`, `blob`,
    /// `prefix`, `min`, or `opaque`.
    pub kind: &'static str,
    /// Human rendering of the component.
    pub text: String,
    /// The raw component bytes.
    pub bytes: Vec<u8>,
}

impl KeyComponent {
    fn new(kind: &'static str, text: String, bytes: Vec<u8>) -> Self {
        Self { kind, text, bytes }
    }
}

/// Lowercase hex of `bytes`.
fn hex(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        out.push_str(&format!("{byte:02x}"));
    }
    out
}

/// The human name of a key's index ordering, from its leading tag byte.
fn tag_name(tag: u8) -> &'static str {
    match tag {
        ENTITY_KEY_TAG => "entity",
        ATTRIBUTE_KEY_TAG => "attribute",
        VALUE_KEY_TAG => "value",
        HISTORY_KEY_TAG => "history",
        BLOB_KEY_TAG => "blob",
        COVERAGE_KEY_TAG => "coverage",
        CONTEXT_KEY_TAG => "context",
        _ => "unknown",
    }
}

/// Compact human rendering of a decoded value, typed by formatting:
/// strings quoted, entities as their URI, bytes and records as hex.
fn render_value(value: &Value) -> String {
    match value {
        Value::String(text) => format!("{text:?}"),
        Value::Entity(entity) => entity.to_string(),
        Value::Symbol(symbol) => symbol.to_string(),
        Value::Boolean(boolean) => boolean.to_string(),
        Value::UnsignedInt(number) => number.to_string(),
        Value::SignedInt(number) => format!("{number:+}"),
        Value::Decimal(number) => number.to_string(),
        Value::Float(number) => format!("{number:?}"),
        Value::Bytes(bytes) => hex(bytes),
        Value::Record(bytes) => format!("record:{}", hex(bytes)),
        Value::Composite(composite) if composite.is_tuple() => format!(
            "[{}]",
            composite
                .items()
                .map(|item| render_value(&item))
                .collect::<Vec<_>>()
                .join(" ")
        ),
        Value::Composite(composite) if composite.is_list() => format!(
            "({})",
            composite
                .items()
                .map(|item| render_value(&item))
                .collect::<Vec<_>>()
                .join(" ")
        ),
        Value::Composite(composite) if composite.is_set() => format!(
            "#{{{}}}",
            composite
                .items()
                .map(|member| render_value(&member))
                .collect::<Vec<_>>()
                .join(" ")
        ),
        Value::Composite(composite) => format!(
            "{{{}}}",
            composite
                .entries()
                .map(|(key, value)| format!("{} {}", render_value(&key), render_value(&value)))
                .collect::<Vec<_>>()
                .join(", ")
        ),
    }
}

/// The four logical fact fields a `KeyView` reads, in EAV logical
/// order; per-tag arms reorder them into that ordering's sort order.
fn fact_fields<V: KeyView>(view: &V) -> [KeyComponent; 4] {
    let entity = view.entity();
    let attribute = view.attribute();
    let vtype = view.value_type();
    let value = if view.value_is_spilled() {
        let hash = view.value_spill_hash().unwrap_or_default();
        KeyComponent::new("spill", format!("spill:{}", hex(hash)), hash.to_vec())
    } else {
        let payload = view.value_payload();
        let text = match decode_value(vtype, payload) {
            Some((value, _)) => render_value(&value),
            None => hex(payload),
        };
        KeyComponent::new("value", text, payload.to_vec())
    };
    [
        KeyComponent::new(
            "entity",
            String::from_utf8_lossy(entity.raw()).into_owned(),
            entity.raw().to_vec(),
        ),
        KeyComponent::new(
            "attribute",
            String::from_utf8_lossy(attribute.raw()).into_owned(),
            attribute.raw().to_vec(),
        ),
        KeyComponent::new("vtype", vtype.to_string(), vec![vtype.byte()]),
        value,
    ]
}

/// Push the fact fields in `order` (indices into EAV logical order).
fn push_fields(out: &mut Vec<KeyComponent>, order: [usize; 4], fields: [KeyComponent; 4]) {
    let mut fields: Vec<Option<KeyComponent>> = fields.into_iter().map(Some).collect();
    for at in order {
        if let Some(field) = fields[at].take() {
            out.push(field);
        }
    }
}

/// Byte length of the version prefix (origin ‖ edition) that follows
/// the tag in history/coverage keys.
const VERSION_PREFIX: usize = 32 + 8;

/// Decompose a full, variable-length index key into components, in the
/// key's own sort order. A key that does not parse under its tag's
/// schema (unknown tag, truncated history prefix) yields a single
/// `opaque` component — never zero components for non-empty input, so
/// an inspector always has something to show. Empty input yields the
/// `min` marker (the −∞ boundary).
pub fn key_components(bytes: &[u8]) -> Vec<KeyComponent> {
    if bytes.is_empty() {
        return vec![KeyComponent::new("min", "⊥ start".into(), Vec::new())];
    }
    let tag = bytes[0];
    let mut out = vec![KeyComponent::new("index", tag_name(tag).into(), vec![tag])];
    let key = Key::from(bytes.to_vec());

    match tag {
        ENTITY_KEY_TAG => push_fields(&mut out, [0, 1, 2, 3], fact_fields(&EntityKey(&key))),
        ATTRIBUTE_KEY_TAG => push_fields(&mut out, [1, 0, 2, 3], fact_fields(&AttributeKey(&key))),
        VALUE_KEY_TAG => push_fields(&mut out, [2, 3, 1, 0], fact_fields(&ValueKey(&key))),
        // History / coverage: tag ‖ origin(32) ‖ edition(8, BE) ‖ the
        // fact fields under the entity (EAV) ordering.
        HISTORY_KEY_TAG | COVERAGE_KEY_TAG => {
            if bytes.len() < 1 + VERSION_PREFIX {
                return vec![KeyComponent::new("opaque", hex(bytes), bytes.to_vec())];
            }
            let origin = &bytes[1..33];
            let edition = u64::from_be_bytes(bytes[33..41].try_into().unwrap_or_default());
            out.push(KeyComponent::new(
                "origin",
                format!("origin:{}", hex(origin)),
                origin.to_vec(),
            ));
            out.push(KeyComponent::new(
                "edition",
                format!("@{edition}"),
                bytes[33..41].to_vec(),
            ));
            let tail = &bytes[1 + VERSION_PREFIX..];
            if !tail.is_empty() {
                let mut synthetic = Vec::with_capacity(tail.len() + 1);
                synthetic.push(ENTITY_KEY_TAG);
                synthetic.extend_from_slice(tail);
                let tail_key = Key::from(synthetic);
                let fields = fact_fields(&EntityKey(&tail_key));
                if tag == COVERAGE_KEY_TAG {
                    // The covered value's hash, not a spilled value, under
                    // a type byte fixed at `Bytes` (see `coverage_key`).
                    let [entity, attribute, _, value] = fields;
                    out.push(entity);
                    out.push(attribute);
                    let hash = value.text.trim_start_matches("spill:").to_owned();
                    out.push(KeyComponent::new(
                        "reference",
                        format!("value:{hash}"),
                        value.bytes,
                    ));
                    return out;
                }
                push_fields(&mut out, [0, 1, 2, 3], fields);
            }
        }
        // Context: tag ‖ origin, one watermark per origin.
        CONTEXT_KEY_TAG if bytes.len() == CONTEXT_KEY_LENGTH => {
            let origin = &bytes[1..];
            out.push(KeyComponent::new(
                "origin",
                format!("origin:{}", hex(origin)),
                origin.to_vec(),
            ));
        }
        // Blob: tag ‖ blob hash, one content-addressed reference.
        BLOB_KEY_TAG => {
            let hash = &bytes[1..];
            out.push(KeyComponent::new(
                "blob",
                format!("blob:{}", hex(hash)),
                hash.to_vec(),
            ));
        }
        _ => return vec![KeyComponent::new("opaque", hex(bytes), bytes.to_vec())],
    }
    out
}

/// Decompose a span separator. A separator is a front-coded *prefix*
/// of a full key, cut wherever it stops telling its neighbors apart, so
/// a full-key parse would fail past the cut. This reads it leniently,
/// field by field as far as the prefix reaches: the tag, then the
/// leading fields of the key's ordering, each named for what it is.
/// The field the cut falls in is reported as far as it goes. The empty
/// separator is the leftmost span's boundary and yields the `min`
/// marker.
///
/// A separator that is itself a whole key, or a forced seam's separator
/// (the last key before the seam padded with zero bytes past the bound),
/// reads as that key, the padding as a part of kind `padding`.
pub fn separator_components(bytes: &[u8]) -> Vec<KeyComponent> {
    if bytes.is_empty() {
        return vec![KeyComponent::new("min", "⊥ start".into(), Vec::new())];
    }
    // A forced seam's separator is the last key before the seam, padded
    // with zero bytes past the separator bound (`frame_separator`): the
    // key reads as a key, and the padding says what it is.
    // Asked first: a value that runs to the end of its key, as a string's
    // does, would take the zeros in. A real key seldom ends in a run of
    // zero bytes this long; a padded one is taken to the bound.
    // A key may end in zero bytes of its own (a string's terminator), so
    // the shortest whole key the zeros leave is the one padded.
    let zeros = bytes.iter().rev().take_while(|byte| **byte == 0).count();
    if zeros >= FORCED_PADDING {
        let start = bytes.len() - zeros;
        let end = (start..=start + KEY_ZEROS.min(zeros)).find(|end| whole_key(&bytes[..*end]));
        if let Some(end) = end {
            let mut parts = key_components(&bytes[..end]);
            let padding = bytes.len() - end;
            parts.push(KeyComponent::new(
                "padding",
                format!("+{padding} zero bytes: a forced seam after this key"),
                bytes[end..].to_vec(),
            ));
            return parts;
        }
    }
    // A separator that is a whole key reads as one.
    if whole_key(bytes) {
        return key_components(bytes);
    }
    let tag = bytes[0];
    let mut out = vec![KeyComponent::new("index", tag_name(tag).into(), vec![tag])];
    let prefix = &bytes[1..];
    if prefix.is_empty() {
        return out;
    }
    match tag {
        ENTITY_KEY_TAG => fields(&mut out, prefix, &FACT_FIELDS),
        ATTRIBUTE_KEY_TAG => fields(&mut out, prefix, &["attribute", "entity", "vtype", "value"]),
        VALUE_KEY_TAG => fields(&mut out, prefix, &["vtype", "value", "attribute", "entity"]),
        // A history or coverage key opens with its version: a 32-byte
        // origin and an 8-byte big-endian edition, binary that reads as
        // nothing as text. Each is named only when wholly present; what
        // follows is the fact in the entity ordering.
        HISTORY_KEY_TAG | COVERAGE_KEY_TAG => match prefix.get(..32) {
            None => out.push(KeyComponent::new("opaque", hex(prefix), prefix.to_vec())),
            Some(origin) => {
                out.push(KeyComponent::new(
                    "origin",
                    format!("origin:{}", hex(origin)),
                    origin.to_vec(),
                ));
                let rest = &prefix[32..];
                match rest.get(..8) {
                    Some(edition) => {
                        let number = edition
                            .iter()
                            .fold(0u64, |number, byte| (number << 8) | u64::from(*byte));
                        out.push(KeyComponent::new(
                            "edition",
                            format!("@{number}"),
                            edition.to_vec(),
                        ));
                        fields(&mut out, &rest[8..], &FACT_FIELDS);
                    }
                    None if !rest.is_empty() => {
                        out.push(KeyComponent::new("opaque", hex(rest), rest.to_vec()))
                    }
                    None => {}
                }
            }
        },
        CONTEXT_KEY_TAG => out.push(KeyComponent::new(
            "origin",
            format!("origin:{}", hex(prefix)),
            prefix.to_vec(),
        )),
        // Part of a content hash: binary, read as hex.
        BLOB_KEY_TAG => out.push(KeyComponent::new(
            "blob",
            format!("blob:{}", hex(prefix)),
            prefix.to_vec(),
        )),
        // An unknown tag has no field layout to read it by.
        _ => out.push(KeyComponent::new("opaque", hex(prefix), prefix.to_vec())),
    }
    out
}

/// The fewest trailing zero bytes read as a forced seam's padding.
const FORCED_PADDING: usize = 8;

/// The most zero bytes a key ends in of its own.
const KEY_ZEROS: usize = 4;

/// Whether `bytes` is exactly one whole key, not a prefix of one.
fn whole_key(bytes: &[u8]) -> bool {
    match bytes.first() {
        None => false,
        Some(&BLOB_KEY_TAG) => bytes.len() == 33,
        Some(&CONTEXT_KEY_TAG) => bytes.len() == CONTEXT_KEY_LENGTH,
        Some(_) => varkey::parse_key_layout(bytes).is_some(),
    }
}

/// A fact's fields in the entity ordering.
const FACT_FIELDS: [&str; 4] = ["entity", "attribute", "vtype", "value"];

/// Read the key fields in `bytes` in `order`, as far as they reach. A
/// value-type tag is one byte; any other field runs to the next NUL, but
/// a value that ends the ordering runs to the end, since a value may
/// hold NULs.
fn fields(out: &mut Vec<KeyComponent>, bytes: &[u8], order: &[&'static str]) {
    let mut rest = bytes;
    let mut vtype: Option<ValueDataType> = None;
    for (at, kind) in order.iter().enumerate() {
        if rest.is_empty() {
            return;
        }
        if *kind == "vtype" {
            let tag = ValueDataType::from(rest[0]);
            out.push(KeyComponent::new("vtype", tag.to_string(), vec![rest[0]]));
            vtype = Some(tag);
            rest = &rest[1..];
            continue;
        }
        let last = at + 1 == order.len();
        let (field, tail) = match rest.iter().position(|byte| *byte == 0) {
            Some(end) if !(last && *kind == "value") => (&rest[..end], &rest[end + 1..]),
            _ => (rest, &rest[rest.len()..]),
        };
        rest = tail;
        if field.is_empty() {
            continue;
        }
        let text = match (*kind, vtype) {
            ("value", Some(ValueDataType::Bytes | ValueDataType::Record)) => hex(field),
            _ => legible(field),
        };
        out.push(KeyComponent::new(kind, text, field.to_vec()));
    }
    if !rest.is_empty() {
        out.push(KeyComponent::new("opaque", hex(rest), rest.to_vec()));
    }
}

/// `bytes` as text, a byte that is not printable read as `·`, so a
/// separator cut mid-field never shows control characters.
fn legible(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes)
        .chars()
        .map(|char| if char.is_control() { '·' } else { char })
        .collect()
}

#[cfg(test)]
mod tests {
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use dialog_common::Blake3Hash as NodeHash;
    use dialog_search_tree::{Link, Manifest, NoveltyEntry, NoveltyOp, PersistentNodeBody, Scale};

    use super::*;
    use crate::{Entity, EntityKey, Fact, KeyType as _, Value as CorpusValue};

    /// An entity-ordered key for a `test/name` fact on a fresh entity.
    fn fact_key(name: &str) -> Vec<u8> {
        let fact = Fact {
            the: "test/name".parse().expect("attribute parses"),
            of: Entity::new().expect("entity mints"),
            is: CorpusValue::String(name.into()),
        };
        EntityKey::from_fact(&fact, &Manifest::default())
            .into_key()
            .bytes()
            .to_vec()
    }

    /// Spans surface the logical range model: each row carries its
    /// `[separator, until)` bounds, its per-span novelty, and the node
    /// summary carries the total.
    #[dialog_common::test]
    fn it_reports_spans_with_ranges_and_novelty() -> anyhow::Result<()> {
        // Two keys in sort order; the second span's separator is the
        // larger key itself (a key is a prefix of itself), so `low`
        // routes left and `high` routes right.
        let mut keys = [fact_key("a"), fact_key("b")];
        keys.sort();
        let [low, high] = keys;

        let links = vec![
            Link {
                separator: Vec::new().into(),
                node: NodeHash::hash(b"left"),
                scale: Scale::EMPTY,
            },
            Link {
                separator: high.clone().into(),
                node: NodeHash::hash(b"right"),
                scale: Scale::EMPTY,
            },
        ];
        // Tombstone ops need no value, keeping the fixture free of
        // Datum construction. One op left, one right.
        let novelty = vec![
            NoveltyEntry {
                key: low.clone(),
                op: NoveltyOp::Retract,
            },
            NoveltyEntry {
                key: high.clone(),
                op: NoveltyOp::Retract,
            },
        ];
        let body = PersistentNodeBody::<State<Datum>>::index_from_links::<Key>(
            links,
            novelty,
            Manifest::default(),
        )?;
        let bytes: Vec<u8> = body.as_bytes()?.as_ref().to_vec();

        let node = inspect_node(bytes.clone())?;
        assert_eq!(node.kind, "index");
        assert_eq!(node.novelty, 2, "total buffered ops: {node:?}");

        let spans = inspect_spans(bytes.clone())?;
        assert_eq!(spans.len(), 2);
        assert_eq!(spans[0].novelty, 1, "one op pends on the left span");
        assert_eq!(spans[1].novelty, 1, "one op pends on the right span");
        // Each span is a self-contained range: the left span ends where
        // the right begins; the outer bounds are open (−∞, +∞).
        assert!(spans[0].separator.is_empty(), "leftmost is −∞");
        assert_eq!(spans[0].until, high, "left span ends at the boundary");
        assert_eq!(spans[1].separator, high);
        assert!(spans[1].until.is_empty(), "last span is +∞");

        // The buffered ops are the index's entries, each on its span.
        let entries = inspect_entries(bytes.clone())?;
        let placed: Vec<(u64, Option<u64>, &str, &[u8])> = entries
            .iter()
            .map(|entry| (entry.at, entry.span, entry.state, entry.key.as_slice()))
            .collect();
        assert_eq!(
            placed,
            vec![
                (0, Some(0), "removed", low.as_slice()),
                (1, Some(1), "removed", high.as_slice()),
            ]
        );

        let manifest = inspect_manifest(bytes)?;
        assert_eq!(manifest.version, dialog_search_tree::TAGGED_LAYOUT);
        assert_eq!(manifest.fanout_n, Manifest::default().fanout_n as u64);
        Ok(())
    }

    /// Key decomposition helpers: a full entity key parses into its
    /// components; separators stay lenient.
    #[dialog_common::test]
    fn it_decomposes_key_components() {
        let key = fact_key("value");
        let components = key_components(&key);
        let kinds: Vec<&str> = components.iter().map(|part| part.kind).collect();
        assert_eq!(
            kinds,
            vec!["index", "entity", "attribute", "vtype", "value"]
        );
        assert_eq!(components[2].text, "test/name");

        assert_eq!(separator_components(&[])[0].kind, "min");
    }

    /// A separator cut inside the attribute reads as the fields it
    /// reaches: the whole entity, then as much attribute as it carries.
    #[dialog_common::test]
    fn it_reads_a_separator_field_by_field() {
        let key = fact_key("value");
        let full = key_components(&key);
        let entity = &full[1].bytes;
        // tag, entity, its delimiter, and the attribute's first 3 bytes.
        let cut = key.len().min(1 + entity.len() + 1 + 3);
        let separator = separator_components(&key[..cut]);
        let kinds: Vec<&str> = separator.iter().map(|part| part.kind).collect();
        assert_eq!(kinds, vec!["index", "entity", "attribute"], "{separator:?}");
        assert_eq!(&separator[1].bytes, entity);
        assert_eq!(separator[2].text, "tes");
    }

    /// A value-type tag is one byte and no delimited field, so a
    /// separator reads it on its own and the value after it whole: a
    /// Bytes value as hex, NULs and all; a String value as text.
    #[dialog_common::test]
    fn it_reads_a_separators_value_by_its_type() {
        let mut key = vec![ATTRIBUTE_KEY_TAG];
        key.extend_from_slice(b"test/name\0did:key:z6Mk\0");
        key.push(0);
        key.extend_from_slice(&[0xff, 0x00, 0x01]);
        let kinds = |parts: &[KeyComponent]| parts.iter().map(|part| part.kind).collect::<Vec<_>>();
        let separator = separator_components(&key);
        assert_eq!(
            kinds(&separator),
            vec!["index", "attribute", "entity", "vtype", "value"],
            "{separator:?}"
        );
        assert_eq!(separator[3].text, "Bytes");
        assert_eq!(separator[4].text, "ff0001");

        let mut key = vec![VALUE_KEY_TAG, 3];
        key.extend_from_slice(b"Alice\0test/na");
        let separator = separator_components(&key);
        assert_eq!(
            kinds(&separator),
            vec!["index", "vtype", "value", "attribute"]
        );
        assert_eq!(separator[1].text, "String");
        assert_eq!(separator[2].text, "Alice");
        assert_eq!(separator[3].text, "test/na");
    }

    /// A separator that is a whole key reads as that key. A forced seam's
    /// separator, the last key before the seam padded with zero bytes
    /// past the bound, reads as that key and its padding, never as the
    /// zeros of a value or a field.
    #[dialog_common::test]
    fn it_reads_a_forced_seams_separator_as_the_key_before_it() {
        let key = fact_key("left");
        let whole = separator_components(&key);
        assert_eq!(whole, key_components(&key), "a whole key reads as one");

        let mut padded = key.clone();
        padded.resize(513, 0);
        let parts = separator_components(&padded);
        let kinds: Vec<&str> = parts.iter().map(|part| part.kind).collect();
        assert_eq!(
            kinds,
            vec!["index", "entity", "attribute", "vtype", "value", "padding"],
            "{parts:?}"
        );
        assert_eq!(parts[2].text, "test/name");
        assert_eq!(parts[5].bytes.len(), 513 - key.len());
    }

    /// A coverage key carries a hash of the covered value in the spilled
    /// form, whatever the value's size, and nothing is stored under it: an
    /// entry at a coverage key spills nothing, and its key reads the hash
    /// as a reference to the value, not as a spilled value.
    #[dialog_common::test]
    fn it_reads_a_coverage_keys_value_as_a_reference() {
        use crate::history::{Edition, Origin, Version};
        let version = Version::new(Origin::from([7; 32]), Edition::new(3));
        let of: Entity = "did:key:z6MkhaXgBZDvotDkL5257faiztiGiC2QtKLGpbnnEGta2doK"
            .parse()
            .expect("entity parses");
        let the = "test/name".parse().expect("attribute parses");
        let key = crate::coverage_key(
            &version,
            &of,
            &the,
            &CorpusValue::String("a".into()),
            &Manifest::default(),
        );
        let bytes = key.as_ref().to_vec();

        let parts = key_components(&bytes);
        let kinds: Vec<&str> = parts.iter().map(|part| part.kind).collect();
        assert_eq!(
            kinds,
            vec![
                "index",
                "origin",
                "edition",
                "entity",
                "attribute",
                "reference"
            ],
            "{parts:?}"
        );
        assert!(parts[5].text.starts_with("value:"), "{:?}", parts[5]);

        let summary = entry(0, None, bytes, State::Removed);
        assert_eq!(summary.spill, None, "a coverage entry spills nothing");
    }

    /// A history separator names its version rather than reading the
    /// origin's binary as text, and reads the fact after it.
    #[dialog_common::test]
    fn it_reads_a_history_separator_as_its_version() {
        let mut key = vec![HISTORY_KEY_TAG];
        key.extend_from_slice(&[0xff; 32]);
        key.extend_from_slice(&7u64.to_be_bytes());
        key.extend_from_slice(b"did:key:z6Mk\0test/na");
        let separator = separator_components(&key);
        let kinds: Vec<&str> = separator.iter().map(|part| part.kind).collect();
        assert_eq!(
            kinds,
            vec!["index", "origin", "edition", "entity", "attribute"],
            "{separator:?}"
        );
        assert_eq!(separator[1].text, format!("origin:{}", "ff".repeat(32)));
        assert_eq!(separator[2].text, "@7");
        assert_eq!(separator[3].text, "did:key:z6Mk");

        // Cut inside the origin: nothing in it is text.
        let cut = separator_components(&key[..9]);
        assert_eq!(cut[1].kind, "opaque");
        assert_eq!(cut[1].text, "ff".repeat(8));
    }

    /// Blob-index entries decode into their content-derived records:
    /// hash from the key, `{version, size}` from the stored record.
    #[dialog_common::test]
    fn it_reports_blob_records() -> anyhow::Result<()> {
        use dialog_search_tree::Entry;

        let hash = NodeHash::hash(b"blob-bytes");
        let key = crate::BlobKey::new(hash.as_bytes()).0;
        let mut record = vec![1u8];
        record.extend_from_slice(&5u64.to_be_bytes());
        let mut datum = Datum::default();
        datum.blob = Some(record);
        let entries = vec![Entry::new(key, State::Added(datum))];
        let body = PersistentNodeBody::<State<Datum>>::segment_from_entries::<Key>(
            entries,
            Manifest::default(),
        )?;
        let bytes: Vec<u8> = body.as_bytes()?.as_ref().to_vec();

        let records = inspect_blob_records(bytes.clone())?;
        assert_eq!(records.len(), 1, "one blob record: {records:?}");
        assert_eq!(records[0].size, 5);
        assert_eq!(records[0].version, 1);
        assert_eq!(records[0].blob, hash.as_bytes().to_vec());

        // The generic entry view counts it too (with empty claim
        // metadata), so per-node counts line up.
        let generic = inspect_entries(bytes)?;
        assert_eq!(generic.len(), 1);
        assert_eq!(generic[0].origin, Vec::<u8>::new());
        Ok(())
    }
}
