use std::ops::{Deref, RangeInclusive};

use crate::KeyType;
use serde::{Deserialize, Serialize};

use crate::{
    AttributeKeyPart, Entity, EntityKeyPart, Fact, Relation, ValueDataType, key::fact_key,
    key::varkey, key::varkey::KeyParts, key::varkey::ValuePayload,
};
use dialog_search_tree::Manifest;

use super::{Key, KeyView, KeyViewConstruct, KeyViewMut};

/// Tag byte that identifies attribute-based index keys
pub const ATTRIBUTE_KEY_TAG: u8 = 1;

/// A [`KeyType`] that is used when constructing an index of the [`Relation`]s
/// of [`Fact`]s.
#[repr(transparent)]
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct AttributeKey<K>(pub K);

impl AttributeKey<Key> {
    /// Converts this attribute key into a generic key for storage in the search tree
    pub fn into_key(self) -> Key {
        self.0
    }
}

impl KeyViewConstruct for AttributeKey<Key> {
    fn min() -> Self {
        Self(Key::from(varkey::build_key(&KeyParts::min(
            ATTRIBUTE_KEY_TAG,
        ))))
    }

    fn max() -> Self {
        Self(Key::from(varkey::build_key(&KeyParts::max(
            ATTRIBUTE_KEY_TAG,
        ))))
    }
}

impl<K> KeyView for AttributeKey<K>
where
    K: AsRef<[u8]> + Clone,
{
    fn entity(&self) -> EntityKeyPart<'_> {
        EntityKeyPart(varkey::field(
            self.0.as_ref(),
            ATTRIBUTE_KEY_TAG,
            varkey::Field::Entity,
        ))
    }

    fn attribute(&self) -> AttributeKeyPart<'_> {
        AttributeKeyPart(varkey::field(
            self.0.as_ref(),
            ATTRIBUTE_KEY_TAG,
            varkey::Field::Relation,
        ))
    }

    fn value_type(&self) -> ValueDataType {
        varkey::value_type(self.0.as_ref(), ATTRIBUTE_KEY_TAG)
    }

    fn value_payload(&self) -> &[u8] {
        varkey::value_payload(self.0.as_ref(), ATTRIBUTE_KEY_TAG)
    }

    fn value_is_spilled(&self) -> bool {
        varkey::value_is_spilled(self.0.as_ref(), ATTRIBUTE_KEY_TAG)
    }

    fn value_spill_hash(&self) -> Option<&[u8]> {
        varkey::value_spill_hash(self.0.as_ref(), ATTRIBUTE_KEY_TAG)
    }
}

impl KeyViewMut for AttributeKey<Key> {
    fn set_entity(self, entity: EntityKeyPart) -> Self {
        Self(rebuild(self.0, |parts| parts.entity = entity.0.to_vec()))
    }

    fn set_attribute(self, attribute: AttributeKeyPart) -> Self {
        Self(rebuild(self.0, |parts| {
            parts.attribute = attribute.0.to_vec()
        }))
    }

    fn set_value(self, value_type: ValueDataType, value: ValuePayload) -> Self {
        Self(rebuild(self.0, |parts| {
            parts.value_type = value_type;
            parts.value = value;
        }))
    }
}

/// Parse `key`'s components, mutate them, and rebuild the key bytes for the
/// [`ATTRIBUTE_KEY_TAG`] ordering.
///
/// See the note on `key::entity::rebuild`: real keys and both bound sentinels
/// parse, so chained `set_*` calls preserve previously-set fields; the
/// max-parts fallback is a malformed-input safety net.
fn rebuild(key: Key, mutate: impl FnOnce(&mut KeyParts)) -> Key {
    let mut parts =
        varkey::parse_key(key.as_ref()).unwrap_or_else(|| KeyParts::max(ATTRIBUTE_KEY_TAG));
    parts.tag = ATTRIBUTE_KEY_TAG;
    mutate(&mut parts);
    Key::from(varkey::build_key(&parts))
}

impl Default for AttributeKey<Key> {
    fn default() -> Self {
        <Self as KeyViewConstruct>::min()
    }
}

impl<K> AsRef<[u8]> for AttributeKey<K>
where
    K: AsRef<[u8]>,
{
    fn as_ref(&self) -> &[u8] {
        self.0.as_ref()
    }
}

impl<K> Deref for AttributeKey<K>
where
    K: Deref<Target = [u8]>,
{
    type Target = K::Target;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl AttributeKey<Key> {
    /// The keys of the claims of `the`: of the entity `of`, or of every
    /// one.
    pub fn claims(the: &Relation, of: Option<&Entity>) -> RangeInclusive<Key> {
        let bound = |upper| {
            let of = of.map(|of| EntityKeyPart::from(of).0.to_vec());
            let the = AttributeKeyPart::from(the).0.to_vec();
            let parts = KeyParts::bound(ATTRIBUTE_KEY_TAG, upper, of, Some(the), None);
            Key::from(varkey::build_key(&parts))
        };
        bound(false)..=bound(true)
    }

    /// Builds the key for `fact` under the target tree's format `manifest`.
    ///
    /// The format is a parameter rather than a global because it is a property
    /// of the tree being written, not of the process: a fact written into a
    /// tree must be looked up under that same manifest, or a boundary-sized
    /// value inlines on one path and spills on the other and the lookup
    /// misses.
    pub fn from_fact(fact: &Fact, manifest: &Manifest) -> Self {
        Self(fact_key(ATTRIBUTE_KEY_TAG, fact, manifest))
    }
}

impl<K> KeyType for AttributeKey<K>
where
    K: AsRef<[u8]> + Clone + KeyType,
{
    fn bytes(&self) -> &[u8] {
        self.0.as_ref()
    }
}

impl<K> TryFrom<Vec<u8>> for AttributeKey<K>
where
    K: KeyType,
{
    type Error = <K as TryFrom<Vec<u8>>>::Error;

    fn try_from(value: Vec<u8>) -> Result<Self, Self::Error> {
        Ok(AttributeKey(K::try_from(value)?))
    }
}

#[cfg(test)]
mod tests {
    #![allow(unexpected_cfgs)]
    // The dialog_common::test macro requires async test fns; this
    // pure-codec test awaits nothing.
    #![allow(clippy::unused_async)]

    use super::*;
    use crate::Value;

    #[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    /// The keys of one entity's claims take in every value of it, and
    /// nothing of an entity whose name continues its name, sorts beside
    /// it, or of another attribute.
    #[dialog_common::test]
    async fn it_ranges_over_the_claims_of_one_entity_alone() -> anyhow::Result<()> {
        let the: Relation = "doc/title".parse()?;
        let of: Entity = "doc:one".parse()?;
        let key = |the: &str, of: &str, is: Value| -> anyhow::Result<Key> {
            let fact = Fact {
                the: the.parse()?,
                of: of.parse()?,
                is,
            };
            Ok(AttributeKey::from_fact(&fact, &Manifest::default()).into_key())
        };
        let one = AttributeKey::claims(&the, Some(&of));
        let every = AttributeKey::claims(&the, None);

        for is in [
            Value::String(String::new()),
            Value::String("z".repeat(10_000)),
            Value::Boolean(false),
            Value::Entity(of.clone()),
            Value::Bytes(vec![0xFF; 64]),
        ] {
            let held = key("doc/title", "doc:one", is.clone())?;
            assert!(one.contains(&held), "{is:?}");
            assert!(every.contains(&held), "{is:?}");
        }
        for other in ["doc:one1", "doc:one/two", "doc:one-", "doc:on", "doc:onf"] {
            let beside = key("doc/title", other, Value::Boolean(true))?;
            assert!(!one.contains(&beside), "{other}");
            assert!(every.contains(&beside), "{other}");
        }
        for other in ["doc/titles", "doc/titl", "doc/titlf"] {
            let beside = key(other, "doc:one", Value::Boolean(true))?;
            assert!(!one.contains(&beside), "{other}");
            assert!(!every.contains(&beside), "{other}");
        }
        Ok(())
    }
}
