//! Internal data representation for storing facts in indexes.
//!
//! This module defines the [`Datum`] type: the per-entry payload stored
//! alongside a key in the probabilistic search tree indexes.
//!
//! The key already carries the entity, attribute, value type, and (for a value
//! within the inline threshold) the value itself in order-preserving form, so
//! the payload no longer duplicates them. For a *spilled* value (whose key
//! carries just a 32-byte reference), the raw value bytes are not in the payload
//! either: they live as a content-addressed block in the archive block store,
//! keyed by that same 32-byte reference (written on commit by
//! [`CorpusExt::apply`](crate::tree::CorpusExt::apply) and fetched
//! on read). The payload holds the revision versions a claim carries and, in
//! the history and blob regions, their records. A [`Fact`] is reconstructed
//! from the key (plus the fetched spilled block, if any) by
//! [`Fact::from_key_datum`]/[`Fact::from_key_datum_with_value`].

use rkyv::Archive;
use serde::{Deserialize, Serialize};

use crate::ValueType;

use crate::Fact;
use crate::history::Version;
use crate::history::named::Named;

#[cfg(doc)]
use crate::{Entity, Relation, tree::Corpus, tree::Stamp};

/// A [`Datum`] is the per-entry payload stored against a key in the
/// fact indexes ([`Corpus`]): the parts of a fact the key does not
/// already carry.
#[derive(
    Clone, Debug, PartialEq, Serialize, Deserialize, Archive, rkyv::Serialize, rkyv::Deserialize,
)]
#[rkyv(
    derive(PartialEq),
    compare(PartialEq),
    attr(allow(clippy::partial_pub_fields))
)]
// The reserved slot is the one private field, here and in the archived form:
// nothing outside this module may set or read it, and every other field
// stays public.
#[allow(clippy::partial_pub_fields)]
pub struct Datum {
    /// In a history or coverage record, which claims it takes out of those
    /// at the versions it supersedes (a [`Named`]). Empty in one that
    /// supersedes nothing, in a retraction that names all of them for the
    /// value its key holds, and in any record of an older release: an
    /// assertion then takes out all of them (#1419).
    ///
    /// In any other entry it is reserved: the slot held the per-fact cause, a
    /// hash reference to a predecessor fact. No write fills it there and
    /// nothing reads it; only whether it is filled is looked at, to size the
    /// entry. The slot is first and named `cause` on the wire, so that every
    /// stored entry keeps its archived and serde layout, and a release that
    /// knows the slot as the cause reads the record as one without it. A
    /// filled slot of a fact,
    /// read from an entry a writer of the per-fact cause stored, is kept by
    /// a clone, by [`Datum::absorb_versions`] and [`Datum::retire_covered`],
    /// and by a write beside its entry. A merge of two entries at one key
    /// keeps the winner's slot. A write that builds the entry anew (an
    /// assertion of its claim, except a cardinality-one assertion of the
    /// value a read already returns, which writes nothing) empties it. A
    /// retraction of its claim, or a cardinality-one write that replaces
    /// it, deletes the entry, slot included. It goes with the next change
    /// to the tree format.
    #[serde(rename = "cause")]
    reserved: Option<Reserved>,
    /// An opaque record carried ONLY by the blob index
    /// ([`BlobRecord`](crate::BlobRecord)), never by an EAV/AEV/VAE fact. Blob
    /// keys occupy a tag range disjoint from the fact indexes, so a blob
    /// entry's `Datum` is never seen by the fact scan; this field is its
    /// storage. It is NOT the raw bytes of a spilled value — those live as a
    /// content-addressed block in the archive, keyed by the key's 32-byte
    /// reference.
    pub blob: Option<Vec<u8>>,
    /// The [`Version`] of the revision that produced this [`Datum`], when it
    /// was committed through a version-tagged write (see
    /// [`CorpusExt::apply_versioned`](crate::tree::CorpusExt::apply_versioned)).
    /// Data written unversioned ([`Stamp::Unversioned`]) carries no version.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<Version>,
    /// Additional claim versions collapsed into this entry. The fact
    /// orderings address a claim by `(entity, attribute, value)`, so two
    /// writers' claims of the *identical* value stand at ONE key:
    /// [`Datum::version`] carries one of them and this field the rest,
    /// sorted and deduplicated. Everything that reasons about the entry's
    /// claims consults the whole set ([`Datum::versions`]): a retraction
    /// covers all of them, a covering record retires only the versions it
    /// names (the fact stays live while any collapsed claim remains
    /// uncovered), and merge contests union the two sides' sets. Always
    /// empty on history records and unversioned data.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub collapsed: Vec<Version>,
    /// For history records (entries under
    /// [`HISTORY_KEY_TAG`](crate::HISTORY_KEY_TAG)): the versions of the
    /// prior claims on the same `(entity, attribute)` that this record
    /// supersedes. Always empty on index data.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub supersedes: Vec<Version>,
    /// For history records: whether this record withdraws (retracts) its
    /// value rather than asserting it. Always `false` on index data.
    #[serde(default)]
    pub retraction: bool,
}

/// The content of [`Datum`]'s reserved slot, laid out as the per-fact
/// cause it once held: 32 bytes, archived and serialized as the newtype it
/// was, under its old name, so a filled slot reads and writes back the same
/// bytes.
#[repr(transparent)]
#[derive(
    Clone, Debug, PartialEq, Serialize, Deserialize, Archive, rkyv::Serialize, rkyv::Deserialize,
)]
#[serde(rename = "Cause")]
#[rkyv(derive(PartialEq), compare(PartialEq))]
struct Reserved([u8; 32]);

impl Default for Datum {
    /// An entry that carries nothing beyond its key: no version, no
    /// record, and an empty reserved slot.
    fn default() -> Self {
        Self {
            reserved: None,
            blob: None,
            version: None,
            collapsed: Vec::new(),
            supersedes: Vec::new(),
            retraction: false,
        }
    }
}

impl Datum {
    /// The payload for `fact`: an entry carrying nothing beyond its key
    /// until a write stamps its version. A spilled value's bytes are written
    /// separately as a content-addressed block in the archive (keyed by the
    /// key's 32-byte reference), so the payload never carries value bytes.
    pub fn for_fact(_fact: &Fact) -> Self {
        Self::default()
    }

    /// Whether the reserved slot holds anything: an entry written with a
    /// per-fact cause, or a record that names a claim it replaced. For
    /// sizing an entry.
    pub(crate) fn has_reserved(&self) -> bool {
        self.reserved.is_some()
    }

    /// Which claims at the versions it supersedes this record takes out,
    /// when it says so.
    pub(crate) fn named(&self) -> Option<Named> {
        let Reserved(bytes) = self.reserved.as_ref()?;
        Named::from_bytes(bytes)
    }

    /// Whether this is the history record of a value that one commit took back
    /// and wrote again: the claims it supersedes are earlier ones of that value,
    /// and of no other. `false` for a record of a release that names no claim.
    pub fn is_written_again(&self) -> bool {
        let named = self.named();
        !self.retraction && named.is_some_and(|named| named.own && !named.beside)
    }

    /// Say which claims this record takes out.
    pub(crate) fn set_named(&mut self, named: Option<Named>) {
        self.reserved = named.map(|named| Reserved(named.to_bytes()));
    }

    /// Every claim version this entry stands for: the primary
    /// [`version`](Datum::version) plus the [`collapsed`](Datum::collapsed)
    /// set.
    pub fn versions(&self) -> impl Iterator<Item = &Version> {
        self.version.iter().chain(self.collapsed.iter())
    }

    /// Fold another claim's versions into this entry (the two claims stand
    /// at the same key, i.e. assert the same fact), CANONICALIZING the
    /// result: the union is sorted and deduplicated, the smallest version
    /// becomes the primary and the rest the collapsed set. Canonical form
    /// is load-bearing for convergence: two replicas can reach the same
    /// claim-version set through different intermediate entries (one saw
    /// the claims arrive one by one, the other received an already-fused
    /// copy with observed versions stripped by the R1 screen), and their
    /// entries must be byte-identical whenever their sets agree — an
    /// input-dependent primary would leave same-set entries with
    /// different bytes that no further exchange can reconcile (every
    /// version being mutually observed, the screens strip everything and
    /// the trees never converge). [`retire_covered`](Datum::retire_covered)
    /// re-canonicalizes the same way.
    pub fn absorb_versions<'a>(&mut self, versions: impl IntoIterator<Item = &'a Version>) {
        let mut all: Vec<Version> = self.versions().copied().collect();
        all.extend(versions.into_iter().copied());
        all.sort();
        all.dedup();
        let mut all = all.into_iter();
        self.version = all.next().or(self.version);
        self.collapsed = all.collect();
    }

    /// Whether this record names a version `held` stands at among those it
    /// supersedes.
    pub fn names(&self, held: &Datum) -> bool {
        held.versions()
            .any(|version| self.supersedes.contains(version))
    }

    /// Retire the claims `covered` names from this entry: `None` when every
    /// claim is covered (the fact dies), or the entry standing on its
    /// surviving claims in the same canonical form
    /// [`absorb_versions`](Datum::absorb_versions) maintains (smallest
    /// surviving version primary, rest collapsed, sorted) so both replicas
    /// of a partial retirement produce identical bytes.
    pub fn retire_covered(&self, covered: &[Version]) -> Option<Datum> {
        let mut survivors: Vec<Version> = self
            .versions()
            .filter(|version| !covered.contains(version))
            .copied()
            .collect();
        if self.version.is_none() {
            // An unversioned entry cannot be covered by version.
            return Some(self.clone());
        }
        survivors.sort();
        survivors.dedup();
        let mut survivors = survivors.into_iter();
        let primary = survivors.next()?;
        Some(Datum {
            version: Some(primary),
            collapsed: survivors.collect(),
            ..self.clone()
        })
    }
}

impl ValueType for Datum {}
