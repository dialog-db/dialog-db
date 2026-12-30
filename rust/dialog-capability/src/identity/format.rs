//! The format fields a branch head carries about its tree.
//!
//! A head says what a reader must understand to read the tree it names,
//! the way a search-tree node's manifest says how its tree is laid out
//! (`dialog-search-tree`'s `manifest.rs`), and by the same rules:
//!
//! - The fields are a sequence of `code, length, value`, each integer a
//!   bijou64 varint, in strictly ascending code order. A known field's
//!   value is one integer, and a field equal to its default is left out,
//!   so a head with every field at its default carries no bytes at all
//!   and is, byte for byte, a head as releases before the fields minted.
//!   Any other encoding is refused, so one set of fields has one
//!   encoding.
//! - An odd code is critical: it changes what a reader must understand,
//!   and a reader refuses a head carrying an odd code it does not know.
//!   An even code is a hint a reader may ignore. One it does not know is
//!   not carried into the heads it mints; what becomes of one it knows is
//!   for that field to say.
//!
//! There are two fields. The format level, code `0x01`, is a number the reader compares: a release reads heads up to
//! [`READS_UP_TO`] and refuses a higher one, whatever it knows about the
//! field. That comparison is the point; a known field whose values are
//! not compared is read whatever its value, as `dialog-search-tree`'s
//! `value_encoding` is by releases that predate a value. The levels:
//!
//! | level | what a reader must understand |
//! |---|---|
//! | 0 | what 0.5.0 wrote; a head carrying no fields |
//! | 1 | what a release that reads level 0 alone would misread or read in part: labels outside the subset 0.5 stores, which it skips as corrupt entries; values of the composite band (maps, lists, records and sets), whose type it does not know; rule bodies in formats 4 to 6, which it sets aside; and records that say which value they take out, which it reads as taking out all that the named commits wrote, and whose keys name that value by its type too, which it does not find the value by |
//!
//! A release that writes something an earlier one would misread raises
//! the level it mints ([`MINTS`]), adds a row here, and reads up to it.
//! Every head it mints is at least at that level, and a merge is at the
//! higher of its two sides.
//!
//! The other field, code `0x02`, is a hint: under the head is what a release
//! at level 0 wrote, whose rules have yet to be migrated. A head at level 0
//! says so by its level. One minted over it is at level 1 and says it with
//! this field, as does one minted over that, until a migration mints a head
//! without it. So whoever takes over a head knows whether it waits, whichever
//! branch it was minted on. A branch that waits does not push, so such a head
//! stays on the replica that minted it.
//! Its value is always 1, and is to stay a constant: a reader can then put the
//! fields back on a head that a release at level 0 stored without them, and
//! tell by the signature.

use bijoux::{Decode as _, Encode as _};
use std::fmt::{self, Formatter};
use std::sync::{Arc, OnceLock};

use serde::de::{Error as DecodeError, SeqAccess, Visitor};
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::history::HistoryError;

/// The code of the format level field.
const LEVEL: u64 = 0x01;

/// The code of the field that says a migration is due.
const AWAITS_MIGRATION: u64 = 0x02;

/// The highest format level this release reads. Tests (and dependents'
/// tests, through the `test-features` feature) read one level more, so
/// a head at a higher level than the release mints can be minted and
/// read before any such level exists.
pub const READS_UP_TO: u64 = if cfg!(any(test, feature = "test-features")) {
    2
} else {
    1
};

/// The format level every head this release mints is at, at least.
pub const MINTS: u64 = 1;

// A release reads every level it mints.
const _: () = assert!(MINTS <= READS_UP_TO);

/// The format fields of a head, as its canonical bytes. They are held as
/// read, so a head re-encodes and verifies byte for byte, and checked
/// when the head is read ([`Fields::level`]). A head is cloned wherever
/// it is read, so the bytes are shared, and no fields hold nothing: a
/// clone allocates nothing.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Fields(Option<Arc<Vec<u8>>>);

impl Serialize for Fields {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_bytes(self.as_bytes())
    }
}

impl<'de> Deserialize<'de> for Fields {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_bytes(FieldsVisitor)
    }
}

/// Reads fields from bytes, sharing the fields this release mints when
/// they are what was read, so reading a head this release minted
/// allocates nothing for them.
struct FieldsVisitor;

impl<'de> Visitor<'de> for FieldsVisitor {
    type Value = Fields;

    fn expecting(&self, formatter: &mut Formatter) -> fmt::Result {
        formatter.write_str("format field bytes")
    }

    fn visit_bytes<E: DecodeError>(self, bytes: &[u8]) -> Result<Fields, E> {
        let minted = Fields::at_level(MINTS);
        if bytes == minted.as_bytes() {
            return Ok(minted);
        }
        Ok(Fields::from_bytes(bytes.to_vec()))
    }

    fn visit_byte_buf<E: DecodeError>(self, bytes: Vec<u8>) -> Result<Fields, E> {
        Ok(Fields::from_bytes(bytes))
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Fields, A::Error> {
        let mut bytes = Vec::with_capacity(seq.size_hint().unwrap_or(0).min(64));
        while let Some(byte) = seq.next_element::<u8>()? {
            bytes.push(byte);
        }
        Ok(Fields::from_bytes(bytes))
    }
}

impl Fields {
    /// The fields of a head at `level`: none at level 0.
    pub fn at_level(level: u64) -> Self {
        if level == 0 {
            return Fields::default();
        }
        // Every head this release mints is at `MINTS` unless a parent is
        // higher, so those fields are encoded once and shared: minting a
        // head allocates nothing for them.
        if level == MINTS {
            static MINTED: OnceLock<Fields> = OnceLock::new();
            return MINTED
                .get_or_init(|| Fields::encode(&[(LEVEL, MINTS)]))
                .clone();
        }
        Fields::encode(&[(LEVEL, level)])
    }

    /// Every set of fields a head this release reads can carry, but none at all:
    /// each level, with a migration due and without.
    pub(crate) fn every_stated() -> impl Iterator<Item = Self> {
        let levels = (1..=READS_UP_TO).map(Self::at_level);
        let due =
            (1..=READS_UP_TO).map(|level| Self::encode(&[(LEVEL, level), (AWAITS_MIGRATION, 1)]));
        levels
            .chain(due)
            .chain([Self::encode(&[(AWAITS_MIGRATION, 1)])])
    }

    /// The canonical bytes of `fields`, each a code and its value, in order of
    /// code and none at its default.
    fn encode(fields: &[(u64, u64)]) -> Self {
        let mut bytes = Vec::new();
        for (code, stated) in fields {
            let mut value = Vec::new();
            stated.encode(&mut value);
            code.encode(&mut bytes);
            (value.len() as u64).encode(&mut bytes);
            bytes.extend_from_slice(&value);
        }
        Fields::from_bytes(bytes)
    }

    /// Fields as stored, unchecked: [`Fields::level`] checks them.
    pub fn from_bytes(bytes: Vec<u8>) -> Self {
        if bytes.is_empty() {
            Fields(None)
        } else {
            Fields(Some(Arc::new(bytes)))
        }
    }

    /// The fields' bytes.
    pub fn as_bytes(&self) -> &[u8] {
        self.0.as_deref().map_or(&[], Vec::as_slice)
    }

    /// Whether the head carries no field.
    pub fn is_empty(&self) -> bool {
        self.0.is_none()
    }

    /// The format level these fields state, checking them as a reader
    /// must: refused when they are not canonical, or carry an odd code
    /// this release does not know. Unknown even codes are read past.
    pub fn level(&self) -> Result<u64, HistoryError> {
        self.stated().map(|(level, _)| level)
    }

    /// Whether what a release at level 0 wrote is under the head and has yet
    /// to be migrated: the head is one it minted, or was minted over one and
    /// no migration ran since.
    pub fn await_migration(&self) -> bool {
        self.stated()
            .is_ok_and(|(level, awaits)| awaits || level == 0)
    }

    /// The format level, and whether the head says a migration is due.
    fn stated(&self) -> Result<(u64, bool), HistoryError> {
        let malformed =
            |what: &str| HistoryError::InvalidReference(format!("malformed head format: {what}"));
        let mut level = 0;
        let mut awaits = false;
        let mut rest = self.as_bytes();
        let mut previous: Option<u64> = None;
        while !rest.is_empty() {
            let (code, read) = u64::decode(rest).map_err(|_| malformed("a field code"))?;
            rest = &rest[read..];
            if previous.is_some_and(|previous| code <= previous) {
                return Err(malformed("field codes out of order or repeated"));
            }
            previous = Some(code);
            let (length, read) = u64::decode(rest).map_err(|_| malformed("a field length"))?;
            rest = &rest[read..];
            let value = usize::try_from(length)
                .ok()
                .and_then(|length| rest.get(..length))
                .ok_or_else(|| malformed("a field running past the end"))?;
            rest = &rest[value.len()..];
            match code {
                LEVEL | AWAITS_MIGRATION => {
                    let stated = u64::decode(value)
                        .ok()
                        .filter(|(_, read)| *read == value.len())
                        .map(|(stated, _)| stated)
                        .ok_or_else(|| malformed("a value that is not one integer"))?;
                    if stated == 0 {
                        return Err(malformed("a field written with its default"));
                    }
                    match code {
                        LEVEL => level = stated,
                        _ => awaits = true,
                    }
                }
                code if code % 2 == 1 => return Err(HistoryError::UnknownField { code }),
                _ => {}
            }
        }
        Ok((level, awaits))
    }

    /// Checks these fields as this release reads them: canonical, no
    /// unknown critical field, and a level it reads.
    pub fn readable(&self) -> Result<(), HistoryError> {
        let level = self.level()?;
        if level > READS_UP_TO {
            return Err(HistoryError::NewerFormat {
                level,
                reads_up_to: READS_UP_TO,
            });
        }
        Ok(())
    }

    /// The fields of a head minted on heads with `parents`' fields: the
    /// highest of their levels and the level this release mints, and that a
    /// migration is due where one of them awaits it. A parent
    /// this release does not read (not canonical, an unknown critical
    /// field, or a level past [`READS_UP_TO`]) is refused with the error
    /// reading it gives, so a head is never minted over one.
    pub fn minted<'a>(parents: impl IntoIterator<Item = &'a Fields>) -> Result<Self, HistoryError> {
        let mut level = MINTS;
        let mut awaits = false;
        for fields in parents {
            fields.readable()?;
            level = level.max(fields.level()?);
            awaits |= fields.await_migration();
        }
        Ok(match awaits {
            true => Fields::encode(&[(LEVEL, level), (AWAITS_MIGRATION, 1)]),
            false => Fields::at_level(level),
        })
    }

    /// These fields on a head a migration mints: none is due under it.
    pub fn migrated(&self) -> Result<Self, HistoryError> {
        Ok(Fields::at_level(self.level()?))
    }
}
