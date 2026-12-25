//! What a record of an assertion says of the claims it takes out (#1419).
//!
//! A record names what it takes out by version, and a version is a commit,
//! which may have written several values of one cell. The key of a retraction
//! holds the one value it retracts. The key of an assertion holds the value
//! it asserts, not the one it replaced, so the record says that beside the
//! versions, as a [`Named`].
//!
//! A record has room to name one claim of another value. When an assertion
//! has replaced several, the commit retracts them in records of their own.

use crate::key::varkey::{ValueRef, parse_key_ref};
use crate::model::decode_value;
use crate::{Blake3Hash, Key, ValueDataType};

/// How many bytes of the hash of its value a [`ClaimName`] keeps: as many as
/// fit.
const KEPT: usize = 30;

/// What a claim is called among those of its cell: the type of its value,
/// and the hash of it. It is read off the value and not off the bytes of the
/// key, so that it is the same in a tree that keys values another way.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct ClaimName([u8; 1 + KEPT]);

impl ClaimName {
    fn new(value_type: ValueDataType, hash: &Blake3Hash) -> Self {
        let mut name = [0; 1 + KEPT];
        name[0] = value_type.into();
        name[1..].copy_from_slice(&hash[..KEPT]);
        Self(name)
    }

    /// The name of the claim at `key`, of any ordering: `None` when the key
    /// or an inline value of it does not parse.
    pub(crate) fn of(key: &Key) -> Option<Self> {
        let parts = parse_key_ref(key.as_ref())?;
        match parts.value {
            ValueRef::Spilled { hash, .. } => {
                Some(Self::new(parts.value_type, &hash.try_into().ok()?))
            }
            ValueRef::Inline(bytes) => {
                let (value, rest) = decode_value(parts.value_type, bytes)?;
                rest.is_empty()
                    .then(|| Self::new(value.data_type(), &value.to_reference()))
            }
        }
    }
}

/// Which claims at the versions it names the record of an assertion takes
/// out: those of its own value, that of one other, both or neither.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct Named {
    /// Whether the claims of the asserted value are among them: the commit
    /// took the value out before it asserted it.
    pub(crate) own: bool,
    /// The claim of another value that is, which the assertion replaced.
    pub(crate) other: Option<ClaimName>,
}

/// Set in the first byte of every [`Named`], so that none is all zeros.
const WRITTEN: u8 = 1;
/// Set when [`Named::own`] is.
const OWN: u8 = 1 << 1;
/// Set when there is a [`Named::other`].
const OTHER: u8 = 1 << 2;

impl Named {
    /// The bytes a record holds.
    pub(crate) fn to_bytes(self) -> [u8; 32] {
        let mut bytes = [0; 32];
        bytes[0] = WRITTEN;
        if self.own {
            bytes[0] |= OWN;
        }
        if let Some(ClaimName(name)) = self.other {
            bytes[0] |= OTHER;
            bytes[1..].copy_from_slice(&name);
        }
        bytes
    }

    /// What `bytes` say: `None` when this release does not know the form,
    /// and then the record is read as one that names no claim.
    pub(crate) fn from_bytes(bytes: &[u8; 32]) -> Option<Self> {
        let (form, name) = bytes.split_first()?;
        if form & WRITTEN == 0 || form & !(WRITTEN | OWN | OTHER) != 0 {
            return None;
        }
        let other = match form & OTHER {
            0 => None,
            _ => Some(ClaimName(name.try_into().ok()?)),
        };
        Some(Self {
            own: form & OWN != 0,
            other,
        })
    }

    /// Whether the claim of another value at `key` is among those taken out.
    /// One whose name cannot be read is, as it is by a record that names
    /// none.
    pub(crate) fn takes(&self, key: &Key) -> bool {
        self.other
            .is_some_and(|other| ClaimName::of(key).is_none_or(|name| name == other))
    }
}

/// What a commit has done so far in the record at one key, for the
/// [`Named`] it ends up with.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct Naming {
    named: Named,
    /// Whether the record names any version.
    covers: bool,
    /// Whether the value was taken out: what an earlier assertion of it
    /// replaced has a record of its own from then on.
    withdrawn: bool,
    /// Whether the record took out a claim whose name cannot be read. It then
    /// names none, and takes out all that stands at its versions.
    nameless: bool,
}

impl Naming {
    /// An assertion that replaced the claim of this name.
    pub(crate) fn replacing(other: Option<ClaimName>) -> Self {
        Self {
            named: Named { own: false, other },
            covers: true,
            nameless: other.is_none(),
            ..Self::default()
        }
    }

    /// An assertion that replaced a claim the commit had written itself, and
    /// that has a retraction of its own. It `covers` what that names.
    pub(crate) fn succeeding(covers: bool) -> Self {
        Self {
            covers,
            ..Self::default()
        }
    }

    /// The value was taken out, and with it claims of earlier commits when
    /// it `covers` any.
    pub(crate) fn withdrawing(covers: bool) -> Self {
        Self {
            named: Named {
                own: covers,
                other: None,
            },
            covers,
            withdrawn: true,
            ..Self::default()
        }
    }

    /// What a stored record says, which an amended commit adds to.
    pub(crate) fn stored(retraction: bool, covers: bool, named: Option<Named>) -> Self {
        match named {
            _ if retraction => Self::withdrawing(covers),
            Some(named) => Self {
                named,
                covers,
                ..Self::default()
            },
            None => Self {
                covers,
                nameless: covers,
                ..Self::default()
            },
        }
    }

    /// What `later` leaves of this one in the record that holds both, and
    /// whether they replaced two claims. The record then names the first, as
    /// it would had the first been stored before the second came, and both
    /// are to be retracted.
    pub(crate) fn then(self, later: Self) -> (Self, bool) {
        let (other, several) = match (self.named.other, later.named.other) {
            _ if later.withdrawn => (later.named.other, false),
            (Some(earlier), Some(later)) => (Some(earlier), earlier != later),
            (earlier, later) => (earlier.or(later), false),
        };
        let both = Self {
            named: Named {
                // A value taken out is named with all the record covered up
                // to then, as the stored record of a retraction is read.
                own: self.named.own || later.named.own || (later.withdrawn && self.covers),
                other,
            },
            covers: self.covers || later.covers,
            withdrawn: self.withdrawn || later.withdrawn,
            nameless: self.nameless || later.nameless,
        };
        (both, several)
    }

    /// What the record says in the end, when it is one of an assertion.
    pub(crate) fn settle(self) -> Option<Named> {
        (!self.nameless).then_some(self.named)
    }
}
