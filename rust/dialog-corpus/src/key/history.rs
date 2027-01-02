//! Key layout for the history region of the corpus.
//!
//! History records live in the same search tree as the EAV/AEV/VAE index
//! entries, under their own leading tag. The logical key is
//!
//! ```text
//! /tag/origin/edition/entity/attribute/value_type/value_reference
//! ```
//!
//! — 202 bytes, which exceeds the tree's fixed key width. It is fit by the
//! same head-plus-hash rule the entity key form already uses one level down
//! (see [`Uri::key_bytes`](crate::Uri::key_bytes)), applied to the whole
//! key: keep an order-preserving raw head, and make the final
//! [`HASH_SIZE`] bytes a Blake3 hash of the *entire* logical key. The hash
//! covers the truncated tails, so two distinct logical keys always produce
//! distinct stored keys, while the raw head keeps the region range-scannable:
//!
//! ```text
//! offset  width  field
//! 0       1      HISTORY_KEY_TAG
//! 1       32     origin
//! 33      8      edition (big-endian)
//! 41      32     entity head (the raw span of the entity key form)
//! 73      57     attribute head (attributes ≤ 57 bytes appear verbatim)
//! 130     32     Blake3 of the full logical key
//! ```
//!
//! The origin leads (after the tag), so one writer's records form one
//! contiguous span of the region, ordered by edition within it. That
//! per-writer contiguity is what lets a graft merge adopt another
//! replica's log wholesale by subtree hash: two sides' novel records
//! cluster apart instead of interleaving by edition, so only origins
//! both sides wrote need merging. Causally ordered listings come from
//! walking the revision DAG, not from scanning this region. The raw
//! entity/attribute heads order one revision's records by entity, then
//! attribute. The only lookup over this region is [`history_claim_range`], which knows
//! every component; revision metadata lives as an ordinary fact in the
//! data indexes (see [`RevisionRecord`](crate::history::RevisionRecord)),
//! not here.
//!
//! Range scans over `(version, entity, attribute)` are exact when the
//! attribute fits its head and no other entity shares the 32-byte entity
//! head; otherwise they are a tight superset and readers re-check the
//! stored record (the full entity and attribute always live in the record).
//! This is an interim shape: a variable-length key redesign of the search
//! tree would drop the trim-and-hash and carry the raw key through — the
//! head layout here is exactly that future key's prefix.

use dialog_search_tree::Manifest;
use std::iter::repeat_n;

use crate::history::{EDITION_LENGTH, ORIGIN_LENGTH, VERSION_LENGTH, Version};
use crate::key::value_payload;
use crate::key::varkey::{
    KeyParts, ValuePayload, ValueRef, build_key, parse_key, parse_key_ref, value_spill_hash,
};
use crate::model::{encode_bytes, encode_key_value_owned};
use crate::{Blake3Hash, ENTITY_KEY_TAG, Entity, Key, Relation, ValueDataType, decode_value};

/// The leading tag byte of history region keys
pub const HISTORY_KEY_TAG: u8 = 3;

/// The leading tag byte of the coverage region: a compact mirror of the
/// history region holding one entry per *covering* record (a retraction,
/// or a replacement with a non-empty supersedes set), with the same key
/// layout under its own tag and no value bytes in the entry. Its purpose
/// is enumerability: "every deletion or replacement since the sync base"
/// is a scoped tree diff over this region alone, without streaming the
/// (value-bearing) assert records interleaved in the history region.
/// This is what lets a graft merge repair adopted subtrees at a cost
/// proportional to the coverage since base, not the write churn.
pub const COVERAGE_KEY_TAG: u8 = 5;

/// Filler width for the value-tail upper bound of a claim range. A value
/// payload never reaches this many trailing `0xFF` bytes, so a bound built
/// this way sorts above every record of the claim.
const VALUE_TAIL_BOUND: usize = 64;

/// Byte offset of the version prefix within a history/coverage key: it
/// follows the single tag byte.
const VERSION_OFFSET: usize = 1;

/// The key at which the record of a claim on `(of, the)` with the given
/// value type and reference, produced by the revision identified by
/// `version`, is stored.
///
/// `manifest` is the target tree's format. A history record reconstructs its
/// claim from its key, so this must be the tree's own manifest: under a
/// different `inline_n` or `spill_prefix` the same claim lands at a different
/// key and the record is unreachable.
pub fn history_key(
    version: &Version,
    of: &Entity,
    the: &Relation,
    value: &crate::Value,
    manifest: &Manifest,
) -> Key {
    tagged_key(HISTORY_KEY_TAG, version, of, the, value, manifest)
}

/// The key at which the coverage entry mirroring a covering record is
/// stored: the same layout as [`history_key`] under [`COVERAGE_KEY_TAG`],
/// with the hash of the value, marked with its type, in the place of the value.
///
/// `manifest` is the target tree's format, as for [`history_key`]: it says
/// which numbers are one value.
pub fn coverage_key(
    version: &Version,
    of: &Entity,
    the: &Relation,
    value: &crate::Value,
    manifest: &Manifest,
) -> Key {
    coverage_key_by(version, of, the, value, manifest, CoverageNames::Typed)
}

/// What a coverage key names its value by.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum CoverageNames {
    /// The hash, marked with the type of the value.
    Typed,
    /// The hash alone, as 0.5 writes and reads it: for a tree that a release
    /// that reads format level 0 alone goes on reading.
    HashAlone,
}

/// The [`coverage_key`] that names its value by `names`.
pub(crate) fn coverage_key_by(
    version: &Version,
    of: &Entity,
    the: &Relation,
    value: &crate::Value,
    manifest: &Manifest,
    names: CoverageNames,
) -> Key {
    let value_type = value.data_type().band(manifest.value_encoding);
    let reference = if value_type == ValueDataType::Number {
        // As a reader finds the number in the key of a claim.
        let encoded = encode_key_value_owned(value, manifest.value_encoding);
        ValueReference::inline(value_type, &encoded)
    } else {
        None
    };
    let reference = reference.unwrap_or_else(|| ValueReference {
        value_type: value_type.into(),
        hash: value.to_reference(),
    });
    let parts = tagged_parts(
        COVERAGE_KEY_TAG,
        version,
        of,
        the,
        ValueDataType::Bytes,
        reference.payload(names),
    );
    Key::from(build_key(&parts))
}

/// What a coverage key tells the value of a claim by: its type, and the hash
/// of its bytes. Values of two types can have the same bytes, as a text and
/// an entity spelled the same do, and so have the same hash.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct ValueReference {
    value_type: u8,
    hash: Blake3Hash,
}

impl ValueReference {
    /// The reference to the value that the key of a claim holds, read off the
    /// key: `None` when the key or an inline value of it does not parse.
    pub(crate) fn of(key: &Key) -> Option<Self> {
        let parts = parse_key_ref(key.as_ref())?;
        match parts.value {
            ValueRef::Spilled { hash, .. } => Some(Self {
                value_type: parts.value_type.into(),
                hash: hash.try_into().ok()?,
            }),
            ValueRef::Inline(bytes) => Self::inline(parts.value_type, bytes),
        }
    }

    /// The reference to the value that `bytes` hold inline in a key.
    fn inline(value_type: ValueDataType, bytes: &[u8]) -> Option<Self> {
        let (value, rest) = decode_value(value_type, bytes)?;
        // Numbers of every type share one type byte in a key, and two of them
        // can have the same bytes, so a number goes by its own type.
        let value_type = match value_type {
            ValueDataType::Number => value.data_type(),
            keyed => keyed,
        };
        rest.is_empty().then(|| Self {
            value_type: value_type.into(),
            hash: value.to_reference(),
        })
    }

    /// Whether the coverage record at `coverage` is of this value.
    pub(crate) fn is_covered_by(&self, coverage: &Key) -> bool {
        self.is_named_by(coverage)
            // 0.5.0, and 0.6 before #1834, stored the hash alone.
            || value_spill_hash(coverage.as_ref(), COVERAGE_KEY_TAG) == Some(&self.hash[..])
    }

    /// Whether the coverage record at `coverage` is of this value, by the
    /// type of the value too.
    pub(crate) fn is_named_by(&self, coverage: &Key) -> bool {
        value_spill_hash(coverage.as_ref(), COVERAGE_KEY_TAG) == Some(&self.name()[..])
    }

    /// The hash, its first byte marked with the type.
    ///
    /// One byte is enough. What has to be told apart are values with the same
    /// hash, which have the same bytes and differ in their type alone. Each type
    /// changes the byte by a number of its own, so they get different names. None
    /// changes it by zero, so no name is the hash alone, which is what 0.5.0
    /// stored. Two values of different bytes are told apart by the 31 bytes left,
    /// as they were by 32.
    ///
    /// The key keeps its length, and nothing is hashed for it.
    fn name(&self) -> Blake3Hash {
        let mut name = self.hash;
        name[0] ^= self.value_type + 1;
        name
    }

    /// The value slot of a coverage key. Coverage stays value-free, which
    /// keeps "every deletion or replacement since the sync base" a cheap
    /// scoped diff instead of one that streams values.
    ///
    /// It has the form of a spilled value whose prefix is EMPTY: the slot
    /// holds the encoding of zero raw bytes (a lone terminator), and the hash
    /// trails the key. The type byte is FIXED at `Bytes`: an empty prefix only
    /// ends itself in the encodings that have a terminator, and under the type
    /// of an integer or a float the parser would take a slot of fixed width,
    /// and eat into the hash.
    fn payload(&self, names: CoverageNames) -> ValuePayload {
        let mut prefix = Vec::new();
        encode_bytes(&[], &mut prefix);
        let name = match names {
            CoverageNames::Typed => self.name(),
            CoverageNames::HashAlone => self.hash,
        };
        ValuePayload::Spilled {
            prefix,
            hash: name.to_vec(),
        }
    }
}

/// The [`history_key`] at `version` of the claim whose entity-ordered key is
/// `claim`: the two are the same bytes after the tag and the version.
pub(crate) fn history_key_of(claim: &Key, version: &Version) -> Key {
    let mut key = vec![HISTORY_KEY_TAG];
    key.extend_from_slice(&version_prefix(version));
    key.extend_from_slice(claim.as_ref().get(1..).unwrap_or_default());
    Key::from(key)
}

/// The entity-ordered key of the claim that the history record at `key` is
/// of: the reverse of [`history_key_of`].
pub(crate) fn claim_of_record(key: &Key) -> Option<Key> {
    let mut claim = vec![ENTITY_KEY_TAG];
    claim.extend_from_slice(key.as_ref().get(1 + VERSION_LENGTH..)?);
    Some(Key::from(claim))
}

/// The [`coverage_key`] at `version` of the claim whose entity-ordered key is
/// `claim`, read off that key: `None` when it does not parse.
pub(crate) fn coverage_key_of(claim: &Key, version: &Version, names: CoverageNames) -> Option<Key> {
    let reference = ValueReference::of(claim)?;
    let mut parts = parse_key(claim.as_ref())?;
    parts.tag = COVERAGE_KEY_TAG;
    parts.version = Some(version_prefix(version));
    parts.value_type = ValueDataType::Bytes;
    parts.value = reference.payload(names);
    Some(Key::from(build_key(&parts)))
}

/// The version bytes as they appear in a history/coverage key:
/// **origin-major, edition-minor**, which is the reverse of
/// [`Version::key_bytes`].
///
/// This clustering is load-bearing: one writer's records occupy a
/// contiguous span ordered by edition, so a graft merge adopts a peer's log
/// as a range rather than gathering scattered entries. Ordering by edition
/// first would interleave every writer.
pub(crate) fn version_prefix(version: &Version) -> [u8; VERSION_LENGTH] {
    let mut bytes = [0u8; VERSION_LENGTH];
    bytes[..ORIGIN_LENGTH].copy_from_slice(version.origin.key_bytes());
    bytes[ORIGIN_LENGTH..].copy_from_slice(&version.edition.key_bytes());
    bytes
}

/// The parts of a history/coverage key. Every component is lossless: unlike
/// the pre-M3 fixed-width history key (which truncated the entity and
/// attribute and leaned on a trailing whole-key hash to disambiguate), a
/// record reconstructs from its key alone.
fn tagged_parts(
    tag: u8,
    version: &Version,
    of: &Entity,
    the: &Relation,
    value_type: ValueDataType,
    value: ValuePayload,
) -> KeyParts {
    KeyParts {
        tag,
        entity: of.as_str().as_bytes().to_vec(),
        attribute: the.as_str().as_bytes().to_vec(),
        value_type,
        value,
        version: Some(version_prefix(version)),
    }
}

fn tagged_key(
    tag: u8,
    version: &Version,
    of: &Entity,
    the: &Relation,
    value: &crate::Value,
    manifest: &Manifest,
) -> Key {
    // The value rides the key inline exactly as it does in the fact
    // orderings, through the same inline-vs-spill decision, so a record
    // reconstructs its claim from its key. Storing a bare reference here
    // would make the value unrecoverable: unlike a spilled fact (whose bytes
    // live in the archive under that reference), nothing else carries it.
    let payload = value_payload(value, manifest);
    let parts = tagged_parts(
        tag,
        version,
        of,
        the,
        value.data_type().band(manifest.value_encoding),
        payload,
    );
    Key::from(build_key(&parts))
}

/// The inclusive bounds of the key range covering every history record of
/// claims on `(of, the)` produced by the revision identified by `version`.
///
/// Every component is lossless now, so the range is exact on
/// `(version, entity, attribute)`: it brackets the value tail alone. Readers
/// no longer need to re-check the entity and attribute of each hit.
pub fn history_claim_range(version: &Version, of: &Entity, the: &Relation) -> (Key, Key) {
    let mut min = Vec::new();
    min.push(HISTORY_KEY_TAG);
    min.extend_from_slice(&version_prefix(version));
    encode_bytes(of.as_str().as_bytes(), &mut min);
    encode_bytes(the.as_str().as_bytes(), &mut min);
    // The value tail follows: a type byte then the payload. Bracket it from
    // the smallest type byte to above every value of the largest, so the
    // range spans exactly this claim's records whatever their values.
    let mut max = min.clone();
    min.push(u8::MIN);
    max.extend(repeat_n(u8::MAX, 1 + VALUE_TAIL_BOUND));
    (Key::from(min), Key::from(max))
}

/// The half-open bounds of the key range covering every history record
/// produced by the revision identified by `version`.
///
/// The version prefix leads the key (after the tag), so one revision's
/// records form a contiguous span and this is an exact prefix range.
///
/// Unlike [`history_claim_range`] the bounds are half-open, and that is
/// load-bearing rather than a stylistic choice: what follows the version
/// prefix here is the entity, whose encoding is UNBOUNDED in length. A
/// filler-run upper bound (the trick [`history_claim_range`] and
/// [`history_region_range`] use, where only a bounded value tail follows)
/// would silently drop every record whose entity encodes longer than the
/// run. Incrementing the prefix instead bounds the span exactly, whatever
/// the entities in it.
///
/// The upper bound is the successor of the tagged version prefix. When the
/// version is all `0xFF` the carry reaches the tag itself, and the bound
/// becomes the next region's tag — correct, since that version's span runs
/// to the end of this region.
pub fn history_version_range(version: &Version) -> (Key, Key) {
    let mut min = vec![HISTORY_KEY_TAG];
    min.extend_from_slice(&version_prefix(version));

    // Increment the prefix to the next distinct version span: strip the
    // trailing `0xFF` run, then bump the last byte below it. Everything
    // under `min` sorts below this and nothing at the next version does.
    let mut max = min.clone();
    while let Some(&last) = max.last() {
        if last == u8::MAX {
            max.pop();
        } else {
            let at = max.len() - 1;
            max[at] += 1;
            break;
        }
    }

    (Key::from(min), Key::from(max))
}

/// The inclusive bounds of the key range covering the entire history region.
///
/// The upper bound needs a full filler run, not a single `0xFF`: a history
/// key is the tag followed by a 32-byte origin, and an origin whose hash
/// begins with `0xFF` produces keys that sort ABOVE the two-byte
/// `[tag, 0xFF]` (longer key, equal prefix) — a short bound silently drops
/// that writer's entire span from region scans.
pub fn history_region_range() -> (Key, Key) {
    let mut max = vec![HISTORY_KEY_TAG];
    max.extend(repeat_n(u8::MAX, VALUE_TAIL_BOUND));
    (Key::from(vec![HISTORY_KEY_TAG]), Key::from(max))
}

/// The [`Version`] component of a history region key
pub fn history_key_version(key: &Key) -> Result<Version, crate::DialogCorpusError> {
    use crate::history::{Edition, Origin};
    let bytes: &[u8] = key.as_ref();
    let at = VERSION_OFFSET;
    if bytes.len() < at + VERSION_LENGTH {
        return Err(crate::DialogCorpusError::InvalidKey(
            "history key is too short to carry a version".to_string(),
        ));
    }
    // Origin-major, edition-minor: the reverse of `Version::key_bytes`.
    let mut origin = [0u8; ORIGIN_LENGTH];
    origin.copy_from_slice(&bytes[at..at + ORIGIN_LENGTH]);
    let mut edition = [0u8; EDITION_LENGTH];
    edition.copy_from_slice(&bytes[at + ORIGIN_LENGTH..at + VERSION_LENGTH]);
    Ok(Version::new(
        Origin::from(origin),
        Edition::from_key_bytes(edition),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::HASH_SIZE;
    use crate::key::varkey::parse_key;
    use std::collections::BTreeSet;
    use std::str::FromStr;
    use std::str::from_utf8;

    fn version(edition: u64, origin: u8) -> Version {
        use crate::history::{Edition, Origin};
        Version::new(Origin::from([origin; 32]), Edition::new(edition))
    }

    /// Every coverage key must parse, whatever the covered value's type.
    /// The empty-prefix spilled form only self-delimits for terminated
    /// (string-ish) encodings; carrying the covered value's own type byte
    /// made the parser consume a fixed-width slot (16 bytes for ints, 8 for
    /// floats) out of a 1-byte slot, eating into the trailing hash — every
    /// coverage entry mirroring a covering write on an int- or float-valued
    /// fact was unparseable, and the first graft pull to touch one failed.
    #[test]
    fn it_parses_coverage_keys_for_every_value_type() -> anyhow::Result<()> {
        let of = Entity::from_str("test:sensor")?;
        let the = Relation::from_str("sensor/reading")?;
        for value in [
            crate::Value::UnsignedInt(5),
            crate::Value::SignedInt(-5),
            crate::Value::Float(1.5),
            crate::Value::Boolean(true),
            crate::Value::String("text".into()),
            crate::Value::Bytes(vec![1, 2, 3]),
            crate::Value::Entity(Entity::from_str("test:other")?),
            crate::Value::Symbol(Relation::from_str("some/symbol")?),
            crate::Value::Record(vec![9, 9]),
        ] {
            let key = coverage_key(&version(2, 7), &of, &the, &value, &Manifest::default());
            let parts = parse_key(key.as_ref()).unwrap_or_else(|| {
                panic!("coverage key for {:?} did not parse", value.data_type())
            });
            assert_eq!(from_utf8(&parts.entity)?, of.as_str());
            assert_eq!(from_utf8(&parts.attribute)?, the.as_str());
            assert!(
                parts.value.is_reference(),
                "a coverage entry carries the covered value by reference"
            );
        }
        Ok(())
    }

    /// Two covering writes by one revision on the same `(entity, attribute)`
    /// slot (a same-batch retract of two values of a cardinality-many
    /// attribute) must land at distinct coverage keys, or one entry
    /// overwrites the other and graft repair misses a deletion.
    #[test]
    fn it_separates_coverage_keys_of_distinct_covered_values() -> anyhow::Result<()> {
        let of = Entity::from_str("test:task")?;
        let the = Relation::from_str("task/label")?;
        let at = version(3, 9);
        let key = |value| coverage_key(&at, &of, &the, &value, &Manifest::default());
        let left = key(crate::Value::String("urgent".into()));
        let right = key(crate::Value::String("blocked".into()));
        assert_ne!(left, right);
        // The same bytes under two types are two values.
        let text = key(crate::Value::String("id:a".into()));
        let entity = key(crate::Value::Entity(Entity::from_str("id:a")?));
        assert_ne!(text, entity);
        let below = key(crate::Value::SignedInt(-1));
        let most = key(crate::Value::UnsignedInt(u128::MAX));
        assert_ne!(below, most);
        Ok(())
    }

    /// Of values with the same bytes, each type gets a name of its own, and
    /// none gets the hash alone, which 0.5.0 stored.
    #[test]
    fn it_names_a_hash_differently_for_every_type() {
        let types = ValueDataType::ALL.map(u8::from);
        for first in [u8::MIN, 0x17, u8::MAX] {
            let mut hash = [7; HASH_SIZE];
            hash[0] = first;
            let names: BTreeSet<_> = types
                .iter()
                .map(|&value_type| ValueReference { value_type, hash }.name())
                .collect();
            assert_eq!(names.len(), types.len(), "two types share a name");
            assert!(!names.contains(&hash), "a type's name is the hash alone");
        }
    }

    /// The coverage key of a claim is the same read off its key and made of
    /// its value, whichever way the tree keys numbers and spills values.
    #[test]
    fn it_makes_one_coverage_key_of_a_claim_and_of_its_key() -> anyhow::Result<()> {
        let of = Entity::from_str("test:sensor")?;
        let the = Relation::from_str("sensor/reading")?;
        let at = version(2, 7);
        for value_encoding in [0, crate::NUMBER_BAND] {
            let manifest = Manifest {
                value_encoding,
                ..Manifest::default()
            };
            for value in [
                crate::Value::UnsignedInt(4),
                crate::Value::SignedInt(4),
                crate::Value::Float(4.0),
                crate::Value::Float(1.5),
                crate::Value::SignedInt(-1),
                crate::Value::decimal(dialog_number::Number::from(4u128))?,
                crate::Value::Boolean(true),
                crate::Value::String("text".into()),
                crate::Value::String("long".repeat(4096)),
                crate::Value::Bytes(vec![0, 1, 2]),
                crate::Value::Entity(of.clone()),
                crate::Value::Symbol(the.clone()),
                crate::Value::Record(vec![9, 9]),
            ] {
                let record = history_key(&at, &of, &the, &value, &manifest);
                let claim = claim_of_record(&record).expect("the record is of a claim");
                for names in [CoverageNames::Typed, CoverageNames::HashAlone] {
                    let made = coverage_key_by(&at, &of, &the, &value, &manifest, names);
                    let read = coverage_key_of(&claim, &at, names);
                    assert_eq!(read, Some(made.clone()), "{value:?}");
                    let reference = ValueReference::of(&claim).expect("it parses");
                    assert!(reference.is_covered_by(&made), "{value:?}");
                    assert_eq!(reference.is_named_by(&made), names == CoverageNames::Typed);
                }
            }
        }
        Ok(())
    }

    /// The history region range must contain every writer's span, including
    /// an origin whose hash begins with `0xFF`: a two-byte upper bound
    /// `[tag, 0xFF]` sorts *below* that writer's longer keys, silently
    /// dropping its entire log from region scans.
    #[test]
    fn it_contains_high_origins_in_the_history_region_range() -> anyhow::Result<()> {
        use crate::history::{Edition, Origin};
        let of = Entity::from_str("test:entity")?;
        let the = Relation::from_str("test/attribute")?;
        let high = Version::new(Origin::from([0xFF; 32]), Edition::new(1));
        let key = history_key(
            &high,
            &of,
            &the,
            &crate::Value::String("value".into()),
            &Manifest::default(),
        );
        let (min, max) = history_region_range();
        assert!(key >= min, "high-origin key sorts above the region minimum");
        assert!(key <= max, "high-origin key sorts below the region maximum");
        Ok(())
    }

    /// A version range brackets its own revision's keys and excludes the
    /// neighbouring versions on either side — including the origin-mate at
    /// the adjacent edition, which is the nearest key in the region.
    #[test]
    fn it_brackets_one_version() -> anyhow::Result<()> {
        let of = Entity::from_str("test:entity")?;
        let the = Relation::from_str("test/attribute")?;
        let key = |version: &Version| {
            history_key(
                version,
                &of,
                &the,
                &crate::Value::String("value".into()),
                &Manifest::default(),
            )
        };

        let subject = version(4, 8);
        let (min, max) = history_version_range(&subject);
        let mine = key(&subject);
        assert!(mine >= min && mine < max, "own key falls inside the range");

        // The adjacent editions under the same origin, and another origin
        // entirely, all fall outside.
        for other in [version(3, 8), version(5, 8), version(4, 7), version(4, 9)] {
            let key = key(&other);
            assert!(
                key < min || key >= max,
                "{other} must fall outside the range of {subject}"
            );
        }
        Ok(())
    }

    /// The upper bound must not be a fixed filler run: an entity long
    /// enough to outrun one would sort above it and drop out of the scan.
    /// Incrementing the version prefix bounds the span whatever follows it.
    #[test]
    fn it_brackets_keys_with_long_entities() -> anyhow::Result<()> {
        let subject = version(4, 8);
        let (min, max) = history_version_range(&subject);
        let the = Relation::from_str("test/attribute")?;
        for length in [1usize, 64, 512, 4096] {
            let of = Entity::from_str(&format!("test:{}", "e".repeat(length)))?;
            let key = history_key(
                &subject,
                &of,
                &the,
                &crate::Value::String("value".into()),
                &Manifest::default(),
            );
            assert!(
                key >= min && key < max,
                "a {length}-byte entity must stay inside its version's range"
            );
        }
        Ok(())
    }

    /// An all-`0xFF` version carries the increment into the tag itself. The
    /// bound must still sit above that version's keys — it marks the end of
    /// the history region, which is exactly where its span ends.
    #[test]
    fn it_bounds_the_highest_version() -> anyhow::Result<()> {
        let of = Entity::from_str("test:entity")?;
        let the = Relation::from_str("test/attribute")?;
        use crate::history::{Edition, Origin};
        let highest = Version::new(Origin::from([0xFF; 32]), Edition::from_key_bytes([0xFF; 8]));
        let (min, max) = history_version_range(&highest);
        let key = history_key(
            &highest,
            &of,
            &the,
            &crate::Value::String("value".into()),
            &Manifest::default(),
        );
        assert!(key >= min, "highest-version key sorts above its minimum");
        assert!(key < max, "highest-version key sorts below its bound");
        Ok(())
    }

    /// The key is lossless: entity and attribute round-trip in full, however
    /// long. The fixed-width key this replaces truncated both to a raw head
    /// and leaned on a trailing whole-key hash to tell collisions apart, so a
    /// reader had to re-check every hit against the stored record.
    #[test]
    fn it_round_trips_long_entities_and_attributes() -> anyhow::Result<()> {
        let of = Entity::from_str(&format!("test:{}", "e".repeat(120)))?;
        // At the attribute cap (64 bytes), which the fixed-width key
        // truncated to its 57-byte raw head.
        let the = Relation::from_str(&format!("{}/{}", "n".repeat(31), "p".repeat(32)))?;
        let value = crate::Value::String("value".into());
        let key = history_key(
            &version(1, 7),
            &of,
            &the,
            &value,
            &dialog_search_tree::Manifest::default(),
        );

        let parts =
            parse_key(key.as_ref()).ok_or_else(|| anyhow::anyhow!("history key did not parse"))?;
        assert_eq!(from_utf8(&parts.entity)?, of.as_str());
        assert_eq!(from_utf8(&parts.attribute)?, the.as_str());
        Ok(())
    }

    /// Two claims that share every truncatable prefix but differ in their
    /// tails land at different keys — no collision, and no disambiguating
    /// hash needed.
    #[test]
    fn it_separates_claims_sharing_a_long_prefix() -> anyhow::Result<()> {
        let shared = "test:".to_string() + &"e".repeat(120);
        let left = Entity::from_str(&(shared.clone() + "a"))?;
        let right = Entity::from_str(&(shared + "b"))?;
        let the = Relation::from_str("test/attribute")?;
        let value = crate::Value::String("value".into());
        let at = version(1, 7);

        let left_key = history_key(
            &at,
            &left,
            &the,
            &value,
            &dialog_search_tree::Manifest::default(),
        );
        let right_key = history_key(
            &at,
            &right,
            &the,
            &value,
            &dialog_search_tree::Manifest::default(),
        );
        assert_ne!(left_key, right_key);
        Ok(())
    }

    #[test]
    fn it_recovers_the_version_and_clusters_by_origin() -> anyhow::Result<()> {
        let of = Entity::from_str("test:entity")?;
        let the = Relation::from_str("test/attribute")?;
        let value = crate::Value::String("value".into());

        // One writer's records order by edition within its span.
        let early = version(1, 7);
        let late = version(2, 7);
        let early_key = history_key(
            &early,
            &of,
            &the,
            &value,
            &dialog_search_tree::Manifest::default(),
        );
        let late_key = history_key(
            &late,
            &of,
            &the,
            &value,
            &dialog_search_tree::Manifest::default(),
        );
        assert_eq!(history_key_version(&early_key.clone())?, early);
        assert!(
            early_key < late_key,
            "one origin's keys order by edition within its span"
        );

        // Different writers cluster apart regardless of edition: a lower
        // origin's later edition still sorts before a higher origin's
        // earlier one. This per-writer contiguity is what a graft merge
        // adopts logs by.
        let low_origin_late = version(9, 5);
        let clustered = history_key(
            &low_origin_late,
            &of,
            &the,
            &value,
            &dialog_search_tree::Manifest::default(),
        );
        assert!(
            clustered < early_key,
            "origins cluster before editions order"
        );
        Ok(())
    }

    #[test]
    fn it_disambiguates_truncated_tails_by_whole_key_hash() -> anyhow::Result<()> {
        let version = version(1, 1);
        let value = crate::Value::String("value".into());

        // Two entities sharing a 32-byte head
        let shared = "test:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
        let left = Entity::from_str(&format!("{shared}left"))?;
        let right = Entity::from_str(&format!("{shared}right"))?;
        let the = Relation::from_str("test/attribute")?;
        let left_key = history_key(
            &version,
            &left,
            &the,
            &value,
            &dialog_search_tree::Manifest::default(),
        );
        let right_key = history_key(
            &version,
            &right,
            &the,
            &value,
            &dialog_search_tree::Manifest::default(),
        );
        assert_ne!(left_key, right_key);

        // Two attributes sharing the raw head
        // Long enough that the pre-M3 fixed-width key would have truncated
        // both of these to the same raw head.
        let head = "test/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
        let of = Entity::from_str("test:entity")?;
        let first = Relation::from_str(&format!("{head}x"))?;
        let second = Relation::from_str(&format!("{head}y"))?;
        let first_key = history_key(
            &version,
            &of,
            &first,
            &value,
            &dialog_search_tree::Manifest::default(),
        );
        let second_key = history_key(
            &version,
            &of,
            &second,
            &value,
            &dialog_search_tree::Manifest::default(),
        );
        assert_ne!(first_key, second_key);

        // Same value bytes under a different value type
        let string = crate::Value::String("a".into());
        let bytes = crate::Value::Bytes(vec![b'a']);
        assert_eq!(string.to_reference(), bytes.to_reference());
        let string_key = history_key(
            &version,
            &of,
            &the,
            &string,
            &dialog_search_tree::Manifest::default(),
        );
        let bytes_key = history_key(
            &version,
            &of,
            &the,
            &bytes,
            &dialog_search_tree::Manifest::default(),
        );
        assert_ne!(string_key, bytes_key);

        // Each claim's range now contains exactly its own records. Under the
        // pre-M3 truncated key both entities shared a raw head, so both keys
        // fell inside either range and readers had to re-check every hit
        // against the stored record; the lossless key makes the range exact.
        let (min, max) = history_claim_range(&version, &left, &the);
        let inside = |key: &Key| *key >= min && *key <= max;
        assert!(inside(&left_key), "a claim range contains its own record");
        assert!(
            !inside(&right_key),
            "and excludes another entity's, with no re-check needed"
        );
        Ok(())
    }
}
