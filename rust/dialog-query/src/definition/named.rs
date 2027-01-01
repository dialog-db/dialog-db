//! A definition as it is stored: its canonical value with a version in it,
//! under the entity that names the two.
//!
//! The value stored of `(deduce {:when … :assert …})` is
//! `(deduce {:version "1" :when … :assert …})`, and its entity is
//! `deduce:1:<reference of that value>`. The version is in what is hashed, so
//! one entity has one meaning whatever a later version makes of a spelling,
//! and it can be read off the entity, so a replica tells what it cannot read
//! without fetching it.
//!
//! A version is written in `0` to `9` and `a` to `y`, and a `z` before says
//! that `y` is passed: `1`, …, `y`, `z0`, …, `zy`, `zz0`. No spelling begins
//! another, so entities sort by their versions.

use super::known;
use super::word::word;
use super::{CanonicalError, Definition, ReadError};
use crate::corpus::{Draft, Entity, Value};
use base58::ToBase58 as _;
use thiserror::Error;

/// The newest version this release reads.
pub const VERSION: u64 = 1;

/// The most bytes a rule about syntax is stored in. A reader works out the
/// canonical form of what a peer wrote ([`NamedDefinition::read_canonical`]),
/// so what it reads has a bound, and such a rule with more is refused where it
/// is written. Any other rule is read as it stands and has none.
pub const SIZE: usize = 1 << 16;

/// The key a definition holds its version under.
pub(super) const KEY: &str = "version";

const DIGITS: &[u8] = b"0123456789abcdefghijklmnopqrstuvwxy";

/// `version` as an entity and a value spell it.
pub fn spelled(version: u64) -> String {
    let base = DIGITS.len() as u64;
    let mut spelled = "z".repeat((version / base) as usize);
    spelled.push(DIGITS[(version % base) as usize] as char);
    spelled
}

/// The version `spelled` says, where it is one.
pub fn version(spelled: &str) -> Option<u64> {
    let last = spelled.trim_start_matches('z');
    let more = (spelled.len() - last.len()) as u64;
    let [digit] = last.as_bytes() else {
        return None;
    };
    let at = DIGITS.iter().position(|known| known == digit)? as u64;
    more.checked_mul(DIGITS.len() as u64)?.checked_add(at)
}

/// Whether `entity` is spelled as the entity of a definition, so that what is
/// stored under it is to be judged as one.
pub fn names_definition(entity: &Entity) -> bool {
    parts(entity).is_some()
}

/// The version `entity` says, where it is spelled as a definition's.
pub fn version_of(entity: &Entity) -> Option<u64> {
    parts(entity).map(|(_, version)| version)
}

fn parts(entity: &Entity) -> Option<(&str, u64)> {
    let (kind, rest) = entity.as_str().split_once(':')?;
    let (spelled, reference) = rest.split_once(':')?;
    (matches!(kind, "deduce" | "induce") && !reference.is_empty())
        .then(|| version(spelled))
        .flatten()
        .map(|version| (kind, version))
}

/// A [`Definition`] with the value it is stored as and the entity that names
/// it.
#[derive(Clone, Debug, PartialEq)]
pub struct NamedDefinition {
    entity: Entity,
    value: Value,
    definition: Definition,
}

/// Why what stands under an entity is not the definition it names.
#[derive(Clone, Debug, PartialEq, Error)]
pub enum NamedError {
    /// It is of a version newer than this release reads, and is what its
    /// entity names: a newer release reads it.
    #[error("it is of version {version}, and this release reads up to version {VERSION}")]
    Newer {
        /// The version.
        version: u64,
    },
    /// It is larger than a rule about syntax is ([`SIZE`]).
    #[error("it is {size} bytes, and a rule about syntax is at most {SIZE}")]
    Large {
        /// How large it is.
        size: usize,
    },
    /// The entity is not the one of the value.
    #[error("it is not what {entity} names")]
    Forged {
        /// The entity it stands under.
        entity: Entity,
    },
    /// The value says no version, or one no definition is of.
    #[error("it says no version")]
    Unversioned,
    /// It is not in the grammar.
    #[error(transparent)]
    Read(#[from] ReadError),
    /// It is a definition, written in another way than its canonical one.
    #[error("it is not written in its canonical form")]
    Uncanonical,
    /// It is a definition that has no canonical form.
    #[error("it has no canonical form: {0}")]
    Unnumbered(String),
}

impl Definition {
    /// The version of the definition: the newest among the constructs it uses,
    /// so that one that uses nothing new keeps its entity when a construct is
    /// added. Every construct there is came in the first.
    pub fn version(&self) -> u64 {
        1
    }

    /// The definition as it is stored.
    pub fn named(&self) -> Result<NamedDefinition, CanonicalError> {
        // One that has no value is refused below, with why.
        let Ok(written) = self.write().map(|value| value.to_bytes()) else {
            return self.name();
        };
        if let Some(known) = known::written_as(&written) {
            return Ok(known.as_ref().clone());
        }
        let named = self.name()?;
        known::hold(written, &named);
        Ok(named)
    }

    /// [`named`](Self::named), worked out.
    fn name(&self) -> Result<NamedDefinition, CanonicalError> {
        let mut parts = self.canonical_parts()?;
        stamp(&mut parts, self.version());
        let value = parts.value()?;
        let kind = match self {
            Definition::Deduce(_) => "deduce",
            Definition::Induce(_) => "induce",
        };
        let entity = entity(kind, self.version(), &value)?;
        // What is held is what a reader of the value has.
        let definition = Definition::read_as(&value, true)
            .map_err(|error| CanonicalError::Unread(Box::new(error)))?;
        Ok(NamedDefinition {
            entity,
            value,
            definition,
        })
    }
}

/// The definition stored as `value`, whatever entity it stands under. `None`
/// where it is none this release reads.
pub(crate) fn definition_of(value: &Value) -> Option<Definition> {
    let (_, version) = stamp_of(value)?;
    (1..=VERSION)
        .contains(&version)
        .then(|| Definition::read_as(value, true).ok())?
}

impl NamedDefinition {
    /// `definition` as it stands, its variables numbered already, under the
    /// entity that names it so. For what is never stored: one that says the
    /// same with other numbers has another entity.
    pub(super) fn as_numbered(definition: Definition) -> Result<Self, CanonicalError> {
        let mut parts = definition.draft()?;
        stamp(&mut parts, definition.version());
        let value = parts.value()?;
        let entity = entity("deduce", definition.version(), &value)?;
        Ok(NamedDefinition {
            entity,
            value,
            definition,
        })
    }

    /// The definition stored as `value` under `entity`, or why there is none.
    /// Both may come from anyone.
    ///
    /// Its variables are not numbered again, so what a peer wrote in another
    /// spelling than the canonical one is a rule of its own, as one with a
    /// premise more would be. Whoever writes a rule with
    /// [`named`](Definition::named) writes the one spelling.
    pub fn read(entity: &Entity, value: &Value) -> Result<NamedDefinition, NamedError> {
        if let Some(known) = known::stored_as(entity, value) {
            return Ok(known.as_ref().clone());
        }
        let forged = || NamedError::Forged {
            entity: entity.clone(),
        };
        let (kind, version) = stamp_of(value).ok_or(NamedError::Unversioned)?;
        if self::entity(&kind, version, value).ok().as_ref() != Some(entity) {
            return Err(forged());
        }
        if version == 0 {
            return Err(NamedError::Unversioned);
        }
        if version > VERSION {
            return Err(NamedError::Newer { version });
        }
        Ok(NamedDefinition {
            entity: entity.clone(),
            value: value.clone(),
            definition: Definition::read_as(value, true)?,
        })
    }

    /// [`read`](Self::read) of a value whatever it stands under, with the
    /// entity it is the definition of.
    pub fn of(value: &Value) -> Result<NamedDefinition, NamedError> {
        let (kind, version) = stamp_of(value).ok_or(NamedError::Unversioned)?;
        let entity = self::entity(&kind, version, value).map_err(|_| NamedError::Unversioned)?;
        Self::read(&entity, value)
    }

    /// [`read`](Self::read) of a definition in its canonical form alone, of at
    /// most [`SIZE`] bytes: one rule has one entity, and the same rule in
    /// another spelling, or of a version it does not need, is refused. So a
    /// rule about syntax is read, since two that match one form are in each
    /// other's way.
    pub fn read_canonical(entity: &Entity, value: &Value) -> Result<NamedDefinition, NamedError> {
        let named = Self::read(entity, value)?;
        let size = named.size();
        if size > SIZE {
            return Err(NamedError::Large { size });
        }
        let again = (named.definition.named())
            .map_err(|error| NamedError::Unnumbered(error.to_string()))?;
        if again.entity != named.entity {
            return Err(NamedError::Uncanonical);
        }
        Ok(named)
    }

    /// How many bytes it is stored in.
    pub fn size(&self) -> usize {
        self.value.to_bytes().len()
    }

    /// The entity that names it.
    pub fn entity(&self) -> &Entity {
        &self.entity
    }

    /// The value it is stored as.
    pub fn value(&self) -> &Value {
        &self.value
    }

    /// The definition, its variables numbered.
    pub fn definition(&self) -> &Definition {
        &self.definition
    }
}

fn entity(kind: &str, version: u64, value: &Value) -> Result<Entity, CanonicalError> {
    let name = format!(
        "{kind}:{}:{}",
        spelled(version),
        value.reference().as_bytes().to_base58()
    );
    name.parse()
        .map_err(|_| CanonicalError::Write(super::WriteError::Name(name)))
}

/// Puts `version` in the struct of `parts`, a definition.
fn stamp(parts: &mut Draft, version: u64) {
    let Draft::List(items) = parts else {
        return;
    };
    for item in items {
        if let Draft::Map(body) = item {
            let version = Value::String(spelled(version));
            body.push((Value::String(KEY.into()), Draft::Value(version)));
        }
    }
}

/// The word `value` opens with and the version it holds. `None` where it is no
/// `(word {:version "…"})`.
fn stamp_of(value: &Value) -> Option<(String, u64)> {
    let Value::Composite(form) = value else {
        return None;
    };
    let mut parts = form.items();
    let (true, Some(opens), Some(Value::Composite(body)), None) =
        (form.is_list(), parts.next(), parts.next(), parts.next())
    else {
        return None;
    };
    if !body.is_map() {
        return None;
    }
    let mut held = None;
    for (key, value) in body.entries() {
        if let (Value::String(name), Value::String(spelled)) = (&key, &value)
            && name == KEY
            && held.replace(self::version(spelled)?).is_some()
        {
            return None;
        }
    }
    Some((word(&opens)?.to_string(), held?))
}
