use std::ops::Deref;

use crate::KeyType;
use serde::{Deserialize, Serialize};

use crate::{
    AttributeKeyPart, EntityKeyPart, Fact, ValueDataType, key::fact_key, key::varkey,
    key::varkey::KeyParts, key::varkey::ValuePayload,
};
use dialog_search_tree::{Manifest, SPLIT_VALUE_ORDER};

use super::{Key, KeyView, KeyViewConstruct, KeyViewMut};

/// Tag byte that identifies value-based index keys
pub const VALUE_KEY_TAG: u8 = 2;

/// Tag byte of the attribute-first value order (`attribute ‖ type ‖ value
/// ‖ entity`) a tree under [`SPLIT_VALUE_ORDER`] keys a scalar-valued
/// claim's third order in, so a range over one attribute's values is one
/// key range (`research/split-value-index`). An entity-valued claim keeps
/// [`VALUE_KEY_TAG`] there, and a tree under the default order holds no key
/// of this tag.
pub const ATTRIBUTE_VALUE_KEY_TAG: u8 = 7;

/// The tag of the third order a claim whose value keys as `value_type` is
/// written under, in a tree of format `manifest`: [`VALUE_KEY_TAG`], or
/// under [`SPLIT_VALUE_ORDER`] [`ATTRIBUTE_VALUE_KEY_TAG`] for every value
/// that is not an entity.
pub fn value_index_tag(value_type: ValueDataType, manifest: &Manifest) -> u8 {
    if manifest.value_order == SPLIT_VALUE_ORDER && value_type != ValueDataType::Entity {
        ATTRIBUTE_VALUE_KEY_TAG
    } else {
        VALUE_KEY_TAG
    }
}

/// A [`KeyType`] that is used when constructing an index of the [`Value`]s
/// of [`Fact`]s: a claim's third order, under [`VALUE_KEY_TAG`], or under
/// [`ATTRIBUTE_VALUE_KEY_TAG`] for a scalar claim of a tree whose manifest
/// splits the value order (see [`value_index_tag`]).
#[repr(transparent)]
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct ValueKey<K>(pub K);

impl ValueKey<Key> {
    /// Converts this value key into a generic key for storage in the search tree
    pub fn into_key(self) -> Key {
        self.0
    }
}

impl KeyViewConstruct for ValueKey<Key> {
    fn min() -> Self {
        Self(Key::from(varkey::build_key(&KeyParts::min(VALUE_KEY_TAG))))
    }

    fn max() -> Self {
        Self(Key::from(varkey::build_key(&KeyParts::max(VALUE_KEY_TAG))))
    }
}

impl<K> KeyView for ValueKey<K>
where
    K: AsRef<[u8]> + Clone,
{
    fn entity(&self) -> EntityKeyPart<'_> {
        EntityKeyPart(varkey::field(
            self.0.as_ref(),
            VALUE_KEY_TAG,
            varkey::Field::Entity,
        ))
    }

    fn attribute(&self) -> AttributeKeyPart<'_> {
        AttributeKeyPart(varkey::field(
            self.0.as_ref(),
            VALUE_KEY_TAG,
            varkey::Field::Relation,
        ))
    }

    fn value_type(&self) -> ValueDataType {
        varkey::value_type(self.0.as_ref(), VALUE_KEY_TAG)
    }

    fn value_payload(&self) -> &[u8] {
        varkey::value_payload(self.0.as_ref(), VALUE_KEY_TAG)
    }

    fn value_is_spilled(&self) -> bool {
        varkey::value_is_spilled(self.0.as_ref(), VALUE_KEY_TAG)
    }

    fn value_spill_hash(&self) -> Option<&[u8]> {
        varkey::value_spill_hash(self.0.as_ref(), VALUE_KEY_TAG)
    }
}

impl KeyViewMut for ValueKey<Key> {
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

/// Parse `key`'s components, mutate them, and rebuild the key bytes in its
/// value ordering: [`ATTRIBUTE_VALUE_KEY_TAG`] when the key is one, the
/// [`VALUE_KEY_TAG`] ordering otherwise.
///
/// See the note on `key::entity::rebuild`: real keys and both bound sentinels
/// parse, so chained `set_*` calls preserve previously-set fields; the
/// max-parts fallback is a malformed-input safety net.
fn rebuild(key: Key, mutate: impl FnOnce(&mut KeyParts)) -> Key {
    let tag = match key.as_ref().first() {
        Some(&ATTRIBUTE_VALUE_KEY_TAG) => ATTRIBUTE_VALUE_KEY_TAG,
        _ => VALUE_KEY_TAG,
    };
    let mut parts = varkey::parse_key(key.as_ref()).unwrap_or_else(|| KeyParts::max(tag));
    parts.tag = tag;
    mutate(&mut parts);
    Key::from(varkey::build_key(&parts))
}

impl Default for ValueKey<Key> {
    fn default() -> Self {
        <Self as KeyViewConstruct>::min()
    }
}

impl<K> AsRef<[u8]> for ValueKey<K>
where
    K: AsRef<[u8]>,
{
    fn as_ref(&self) -> &[u8] {
        self.0.as_ref()
    }
}

impl<K> Deref for ValueKey<K>
where
    K: Deref<Target = [u8]>,
{
    type Target = K::Target;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl ValueKey<Key> {
    /// Builds the key for `fact` under the target tree's format `manifest`.
    ///
    /// The format is a parameter rather than a global because it is a property
    /// of the tree being written, not of the process: a fact written into a
    /// tree must be looked up under that same manifest, or a boundary-sized
    /// value inlines on one path and spills on the other and the lookup
    /// misses.
    pub fn from_fact(fact: &Fact, manifest: &Manifest) -> Self {
        let tag = value_index_tag(fact.is.data_type().band(manifest.value_encoding), manifest);
        Self(fact_key(tag, fact, manifest))
    }

    /// The third-order key of the claim another of its index keys names, in
    /// a tree of format `manifest`: the projection [`FromKey`] makes, with the
    /// tag [`value_index_tag`] picks for the key's value. A key that does not
    /// parse projects as [`FromKey`] projects it.
    ///
    /// [`FromKey`]: super::FromKey
    pub fn project<K: KeyView + AsRef<[u8]>>(key: &K, manifest: &Manifest) -> Self {
        match varkey::parse_key(key.as_ref()) {
            Some(mut parts) => {
                parts.tag = value_index_tag(parts.value_type, manifest);
                parts.version = None;
                Self(Key::from(varkey::build_key(&parts)))
            }
            None => <Self as super::FromKey<K>>::from_key(key),
        }
    }
}

impl<K> KeyType for ValueKey<K>
where
    K: AsRef<[u8]> + Clone + KeyType,
{
    fn bytes(&self) -> &[u8] {
        self.0.as_ref()
    }
}

impl<K> TryFrom<Vec<u8>> for ValueKey<K>
where
    K: KeyType,
{
    type Error = <K as TryFrom<Vec<u8>>>::Error;

    fn try_from(value: Vec<u8>) -> Result<Self, Self::Error> {
        Ok(ValueKey(K::try_from(value)?))
    }
}
