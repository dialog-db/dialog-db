use std::collections::BTreeMap;

use dialog_capability::Did;
use ipld_core::ipld::Ipld;
use serde::{Deserialize, Serialize};

use crate::Revision;
use crate::{
    Datum, DialogCorpusError, Entity, Fact, Key, Relation, State, Value,
    key::{EncodedValue, fact_index_keys_with},
};
use dialog_search_tree::Manifest;

use super::{Edition, Origin, REVISION_ATTRIBUTE, Version, verify_issuer_signature};

/// Everything a revision states about itself, as one atomic record.
///
/// Stored as a single fact in the ordinary EAV/AEV/VAE indexes — entity =
/// [`Version::entity`], attribute = [`REVISION_ATTRIBUTE`], value =
/// [`Value::Record`] of this struct's dag-cbor encoding. One record per
/// revision keeps the metadata atomic (a revision is never partially
/// described: the record is present or it is not), makes each step of
/// ancestor traversal a single exact lookup, and is the unit the issuer
/// signs. Individual fields are exposed to queries through formulas over
/// the record rather than stored as separate facts.
///
/// The attribute lives in the reserved `dialog.` namespace: user
/// instructions cannot write it (see
/// [`ReservedRelation`](DialogCorpusError::ReservedAttribute)), so at
/// the library level lineage cannot be corrupted through the ordinary
/// write path. Against a hostile peer crafting records on the wire, the
/// record carries the issuer's signature over every other field, and it
/// binds itself to its slot: the [`Version`] it was recorded under is
/// derivable from the record's own contents ([`RevisionRecord::version`]),
/// so a valid record replayed at a different revision entity is detected
/// just like a tampered one (see [`RevisionRecord::verify`]).
///
/// The revision's tree root is deliberately absent: the record lives
/// inside that tree, so the root cannot appear inside itself. The head
/// `Revision` published to the branch cell carries the root — and its own
/// signature binding the root to the issuer.
///
/// The record can grow. A later release may sign a field this one does not
/// know, and this one keeps it ([`rest`](RevisionRecord::rest)) and checks the
/// signature over it, so the record verifies and is read for what it says
/// here. A field a reader has to know, or a change to what is signed, takes a
/// higher [`format`](RevisionRecord::format), which this release refuses.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct RevisionRecord {
    /// Encoding version of this record, for forward evolution
    pub format: u8,
    /// The branch entity this revision was minted on (the opaque
    /// content-derived identifier folding replica and name — the same
    /// one the head carries)
    pub branch: Entity,
    /// DID of the operator (session key) that minted the revision — the
    /// key whose signature binds this record
    pub issuer: String,
    /// DID of the profile (long-lived key) the issuer *claims* authorized
    /// it. Attribution metadata vouched for by the issuer's signature, not
    /// an authorization proof: binding it cryptographically needs
    /// delegation proofs plus a time-anchoring story (see
    /// `notes/version-control.md`).
    pub authority: String,
    /// Parent revision versions — the revision DAG edge. Empty for
    /// genesis; two entries for a merge.
    pub parents: Vec<Version>,
    /// Skip links: the distinct 2-adic anchors of this revision's
    /// first-parent run, in strictly decreasing edition order — the
    /// level-`k` anchor (most recent ancestor whose edition is divisible
    /// by `2^(k+1)`) is the first entry with that divisibility (see
    /// [`carry_skips`](super::carry_skips)). Empty for genesis and merge
    /// revisions.
    pub skips: Vec<Version>,
    /// The issuer's Ed25519 signature over [`RevisionRecord::payload`] —
    /// this record encoded with an empty signature field. The key is the
    /// one the issuer DID names (`did:key`).
    #[serde(with = "serde_bytes")]
    pub signature: Vec<u8>,
    /// The fields of a later release that this one does not know, as they
    /// were read. They are signed with the others, and written as they are.
    #[serde(flatten)]
    pub rest: BTreeMap<String, Ipld>,
}

/// The current [`RevisionRecord::format`], and the highest this release reads
pub const REVISION_RECORD_FORMAT: u8 = 0;

/// The domain tag opening every revision-record signing payload; the
/// counterpart of `crate::HEAD_SIGNING_DOMAIN` for the other
/// payload kind the same session key signs.
pub const RECORD_SIGNING_DOMAIN: &[u8] = b"dialog/revision-record@1\n";

impl RevisionRecord {
    /// Encode this record into the bytes carried by its [`Value::Record`]
    pub fn to_bytes(&self) -> Result<Vec<u8>, DialogCorpusError> {
        serde_ipld_dagcbor::to_vec(self)
            .map_err(|error| DialogCorpusError::InvalidValue(format!("{error}")))
    }

    /// Decode a record from the bytes of its [`Value::Record`]
    pub fn try_from_bytes(bytes: &[u8]) -> Result<Self, DialogCorpusError> {
        serde_ipld_dagcbor::from_slice(bytes)
            .map_err(|error| DialogCorpusError::InvalidValue(format!("{error}")))
    }

    /// The record of `version` in the bytes of a [`Value::Record`], verified
    /// ([`verify`](Self::verify)).
    ///
    /// Bytes of a later format are another release's
    /// ([`DialogCorpusError::OtherRelease`]), whether they decode or not: it
    /// may read there what this one cannot, so they are not said to be
    /// damaged. Nothing vouches for it.
    pub fn read(bytes: &[u8], version: &Version) -> Result<Self, DialogCorpusError> {
        if let Some(format) = Self::later_format(bytes) {
            return Err(of_later_format(version, format));
        }
        let record = Self::try_from_bytes(bytes)?;
        record.verify(version)?;
        Ok(record)
    }

    /// The format `bytes` name, where that is above the one this release
    /// reads. It is read by itself, since the rest may not decode.
    fn later_format(bytes: &[u8]) -> Option<u64> {
        #[derive(Deserialize)]
        struct Format {
            format: u64,
        }
        let Format { format } = serde_ipld_dagcbor::from_slice(bytes).ok()?;
        (format > u64::from(REVISION_RECORD_FORMAT)).then_some(format)
    }

    /// The canonical signing payload: the record signing domain tag
    /// followed by this record dag-cbor encoded with an empty signature
    /// field, the fields this release does not know included. The tag makes the record and head payload spaces disjoint
    /// by construction — the same session key signs both, and a
    /// signature over one kind must never verify as the other (see
    /// `crate::HEAD_SIGNING_DOMAIN`).
    pub fn payload(&self) -> Result<Vec<u8>, DialogCorpusError> {
        let mut unsigned = self.clone();
        unsigned.signature = Vec::new();
        let mut payload = RECORD_SIGNING_DOMAIN.to_vec();
        payload.extend_from_slice(&unsigned.to_bytes()?);
        Ok(payload)
    }

    /// The [`Origin`] of this record's revision, derived from the branch
    /// entity and issuer the record itself names — the same derivation the
    /// minting replica used
    pub fn origin(&self) -> Origin {
        Origin::derive_from_identifiers([self.branch.as_str(), self.issuer.as_str()])
    }

    /// The [`Edition`] of this record's revision, derived from its parents:
    /// `max(parent editions) + 1`, or the genesis edition when there are
    /// none
    pub fn edition(&self) -> Edition {
        self.parents
            .iter()
            .map(|parent| parent.edition)
            .max()
            .map(|edition| edition.successor())
            .unwrap_or(Edition::GENESIS)
    }

    /// The [`Version`] this record describes, derived entirely from the
    /// record's own contents — so a reader can bind a record to the slot it
    /// was found at
    pub fn version(&self) -> Version {
        Version::new(self.origin(), self.edition())
    }

    /// Verify this record against the version slot it was found at: the
    /// version derived from the record's own contents must be that slot
    /// (a valid record cannot be replayed at another revision entity), and
    /// the signature must verify under the key the issuer DID names. A record
    /// of a later format is refused as [`DialogCorpusError::OtherRelease`]:
    /// this release does not know what it says.
    pub fn verify(&self, version: &Version) -> Result<(), DialogCorpusError> {
        if self.format > REVISION_RECORD_FORMAT {
            return Err(of_later_format(version, self.format.into()));
        }
        let derived = self.version();
        if derived != *version {
            return Err(DialogCorpusError::InvalidSignature(format!(
                "Revision record derives version {derived} but was recorded at {version}"
            )));
        }
        verify_issuer_signature(&self.issuer, &self.payload()?, &self.signature)?;
        Ok(())
    }

    /// The fact carrying this record: a [`Fact`] on the revision
    /// entity under [`REVISION_ATTRIBUTE`], valued with the encoded record
    pub fn to_fact(&self, version: &Version) -> Result<Fact, DialogCorpusError> {
        Ok(Fact {
            the: Relation::try_from(REVISION_ATTRIBUTE.to_string())?,
            of: version.entity(),
            is: Value::Record(self.to_bytes()?),
        })
    }

    /// The tree entries carrying this record: one fact on the revision
    /// entity under the reserved revision attribute, keyed into the
    /// entity- and attribute-ordered indexes. Those are the two shapes
    /// queries take (entity bound: the planner scans EAV; entity free:
    /// AEV), and the durable history reader uses the attribute
    /// ordering. The value ordering is deliberately skipped: a record
    /// blob is unique to its revision and nothing ever looks one up by
    /// value, and skipping it cuts a commit's record write from three
    /// large-leaf rebuilds to two. (Collapsing to one ordering needs
    /// the query planner to learn per-attribute index availability;
    /// until then both query shapes must be served.)
    ///
    /// `manifest` is the target tree's format: the record's value rides its key
    /// through the inline-vs-spill decision, so a read must use the same
    /// manifest to find it. Under a manifest whose `inline_n` is below the
    /// record's size the value spills, and the result carries the block to
    /// store beside the tree.
    pub fn entries(&self, manifest: &Manifest) -> Result<RecordEntries, DialogCorpusError> {
        let version = self.version();
        self.entries_of(manifest, version, self.to_fact(&version)?)
    }

    /// The entries [`entries`](Self::entries) gives, on the entity a
    /// release before the `revision:` scheme named the revision by
    /// ([`Version::legacy_entity`]). Nothing writes these any more; they
    /// are how a test builds the tree such a release left, to see that a
    /// reader still finds the record.
    pub fn legacy_entries(&self, manifest: &Manifest) -> Result<RecordEntries, DialogCorpusError> {
        let version = self.version();
        let fact = Fact {
            of: version.legacy_entity(),
            ..self.to_fact(&version)?
        };
        self.entries_of(manifest, version, fact)
    }

    /// The tree entries carrying `fact`, this record's fact at `version`.
    fn entries_of(
        &self,
        manifest: &Manifest,
        version: Version,
        fact: Fact,
    ) -> Result<RecordEntries, DialogCorpusError> {
        // Only the EAV and AEV orderings are written (see above), so the VAE
        // key this builds is dropped.
        let encoded = EncodedValue::new(&fact.is, manifest);
        let (entity_key, attribute_key, _) =
            fact_index_keys_with(&fact, encoded.value_type, encoded.payload);
        let mut datum = Datum::for_fact(&fact);
        datum.version = Some(version);
        let added = State::Added(datum);

        Ok(RecordEntries {
            entries: vec![(entity_key, added.clone()), (attribute_key, added)],
            spill: encoded.spill,
        })
    }

    /// The record for `revision` —
    /// everything the revision states about itself as one atomic fact,
    /// ready to be signed and written into the tree.
    ///
    /// The `authority` (the profile the issuer acts for) is passed in: the
    /// head does not carry it — its identity is the branch entity plus the
    /// issuer — but the record keeps the attribution readable. The
    /// revision's tree root is deliberately not in the record: the record
    /// lives in that tree, so the root cannot appear inside itself.
    pub fn create(
        revision: &Revision,
        authority: &Did,
        parents: Vec<Version>,
        skips: Vec<Version>,
    ) -> Self {
        Self {
            format: REVISION_RECORD_FORMAT,
            branch: revision.branch.clone(),
            issuer: revision.issuer.to_string(),
            authority: authority.to_string(),
            parents,
            skips,
            signature: Vec::new(),
            rest: BTreeMap::new(),
        }
    }
}

/// The refusal of the record of `version`, of a `format` this release does not
/// read.
fn of_later_format(version: &Version, format: u64) -> DialogCorpusError {
    DialogCorpusError::OtherRelease(format!(
        "the record of revision {version} is of format {format}"
    ))
}

/// Pre-built tree entries to write outside the instruction path (revision
/// records, blob-index machinery), with the value block they need when a
/// value spilled out of its key.
///
/// The write paths ([`CorpusExt::record`](crate::tree::CorpusExt::record),
/// [`BufferedBatch::record`](crate::BufferedBatch::record)) store the block
/// with the entries, so a spilled value is never written without its bytes.
#[derive(Debug, Clone, Default)]
pub struct RecordEntries {
    /// The tree entries.
    pub entries: Vec<(Key, State<Datum>)>,
    /// A spilled value's block: the reference its keys carry and the raw
    /// value bytes stored under it. `None` when every value stays inline.
    pub spill: Option<(crate::Blake3Hash, Vec<u8>)>,
}

impl From<Vec<(Key, State<Datum>)>> for RecordEntries {
    fn from(entries: Vec<(Key, State<Datum>)>) -> Self {
        Self {
            entries,
            spill: None,
        }
    }
}
