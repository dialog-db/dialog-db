use std::str::FromStr;
use std::str::from_utf8;

use serde::{Deserialize, Serialize};

use crate::key::varkey::{self, ValuePayload};
use crate::key::{CoverageNames, coverage_key_by};
use crate::model::decode_value;
use crate::{Datum, DialogCorpusError, Entity, Key, Relation, State, history_key};
use dialog_search_tree::Manifest;

use super::{Cause, Claim, Version};

/// A [`Claim`] paired with its polarity, as stored in the history index.
///
/// Retractions are claims like any other and participate in the same cause
/// lineage — a retraction's cause identifies the claim(s) whose assertion it
/// withdraws — but the history index must remember which of the two a claim
/// was in order to reconstruct state.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum Record {
    /// The claim asserts its value
    Assert(Claim),
    /// The claim withdraws a previous assertion of its value
    Retract(Claim),
}

impl Record {
    /// The [`Claim`] carried by this record, regardless of polarity
    pub fn claim(&self) -> &Claim {
        match self {
            Record::Assert(claim) => claim,
            Record::Retract(claim) => claim,
        }
    }

    /// Whether this record asserts (rather than retracts) its claim
    pub fn is_assertion(&self) -> bool {
        matches!(self, Record::Assert(_))
    }

    /// The tree entry storing this record in the history region of the
    /// corpus: the [`history_key`] for the claim at `version`, and
    /// the claim in [`Datum`] form with the supersedes/retraction fields
    /// carrying what [`Claim::cause`] and the record polarity express.
    ///
    /// `manifest` is the target tree's format; the
    /// key carries the claim's value through that decision (see
    /// [`history_key`]), so it must be the tree's own.
    pub fn into_entry(self, version: &Version, manifest: &Manifest) -> (Key, State<Datum>) {
        let key = self.key(version, manifest);
        (key, self.into_datum(version))
    }

    /// The [`history_key`] this record is stored at, computed without
    /// consuming (or cloning) the record: the commit path needs the key both
    /// to fold same-key records and to write the fold, and cloning a whole
    /// claim per instruction just to learn its key was pure overhead.
    pub fn key(&self, version: &Version, manifest: &Manifest) -> Key {
        let claim = self.claim();
        history_key(version, &claim.of, &claim.the, &claim.is, manifest)
    }

    /// The stored payload half of [`into_entry`](Self::into_entry), for a
    /// caller that already holds the record's key.
    pub fn into_datum(self, version: &Version) -> State<Datum> {
        let retraction = !self.is_assertion();
        let claim = match self {
            Record::Assert(claim) | Record::Retract(claim) => claim,
        };
        let mut datum = Datum::default();
        datum.version = Some(*version);
        datum.supersedes = claim.cause.versions().to_vec();
        datum.retraction = retraction;
        State::Added(datum)
    }

    /// The compact coverage entry mirroring this record, when it covers
    /// anything: the [`coverage_key`](crate::coverage_key) for the claim at `version`, and a
    /// [`Datum`] carrying only what a repair pass needs — the entity, the
    /// attribute, the superseded versions, and the polarity. No value
    /// bytes: coverage matches claims by version, never by content, and
    /// keeping the region value-free is what makes "every deletion or
    /// replacement since the sync base" a cheap scoped diff. `None` for
    /// records that cover nothing (plain assertions, genesis
    /// retractions).
    pub fn coverage_entry(
        &self,
        version: &Version,
        manifest: &Manifest,
    ) -> Option<(Key, State<Datum>)> {
        self.coverage_entry_by(version, manifest, CoverageNames::Typed)
    }

    /// The [`coverage_entry`](Self::coverage_entry) whose key names the value
    /// by `names`.
    pub(crate) fn coverage_entry_by(
        &self,
        version: &Version,
        manifest: &Manifest,
        names: CoverageNames,
    ) -> Option<(Key, State<Datum>)> {
        let claim = self.claim();
        if claim.cause.versions().is_empty() {
            return None;
        }
        let key = coverage_key_by(version, &claim.of, &claim.the, &claim.is, manifest, names);
        let mut datum = Datum::default();
        datum.version = Some(*version);
        datum.supersedes = claim.cause.versions().to_vec();
        datum.retraction = !self.is_assertion();
        Some((key, State::Added(datum)))
    }

    /// Reconstruct a record from its stored key and [`Datum`], for a key
    /// whose value is stored INLINE.
    ///
    /// A convenience over [`Record::try_from_key_datum_with_value`] with no
    /// spilled bytes; a spilled key errors, because the raw value bytes live
    /// in a separate archive block the caller must fetch.
    pub fn try_from_key_datum(key: &Key, datum: Datum) -> Result<Record, DialogCorpusError> {
        Self::try_from_key_datum_with_value(key, datum, None)
    }

    /// Reconstruct a record from its stored key, its [`Datum`], and, for a
    /// *spilled* key, the raw value bytes fetched from the archive block
    /// store.
    ///
    /// The key is lossless (see `key::history`), so entity, attribute and
    /// value all come from it; the payload carries only the lineage the key
    /// does not encode (the superseded versions and the record's polarity).
    /// This mirrors how a fact reconstructs through
    /// [`Fact::from_key_datum_with_value`](crate::Fact::from_key_datum_with_value):
    /// pass `spilled = None` for inline keys and `Some(bytes)` (the block
    /// fetched by the key's 32-byte reference) for spilled ones.
    pub fn try_from_key_datum_with_value(
        key: &Key,
        datum: Datum,
        spilled: Option<Vec<u8>>,
    ) -> Result<Record, DialogCorpusError> {
        let parts = varkey::parse_key(key.as_ref()).ok_or_else(|| {
            DialogCorpusError::InvalidKey("history key did not parse".to_string())
        })?;
        let of = Entity::from_str(from_utf8(&parts.entity).map_err(|error| {
            DialogCorpusError::InvalidEntity(format!("entity key is not UTF-8: {error}"))
        })?)?;
        let the = Relation::from_str(from_utf8(&parts.attribute).map_err(|error| {
            DialogCorpusError::InvalidRelation(format!("attribute key is not UTF-8: {error}"))
        })?)?;
        let is = match &parts.value {
            ValuePayload::Spilled { .. } => {
                let bytes = spilled.ok_or_else(|| {
                    DialogCorpusError::InvalidKey(
                        "history record value spilled; resolve it through the archive".to_string(),
                    )
                })?;
                crate::Value::try_from((parts.value_type, bytes))?
            }
            ValuePayload::Inline(payload) => {
                decode_value(parts.value_type, payload)
                    .ok_or_else(|| {
                        DialogCorpusError::InvalidKey(
                            "history key value payload did not decode".to_string(),
                        )
                    })?
                    .0
            }
        };
        let claim = Claim {
            the,
            of,
            is,
            cause: Cause::new(datum.supersedes),
        };
        Ok(if datum.retraction {
            Record::Retract(claim)
        } else {
            Record::Assert(claim)
        })
    }
}
