//! The identities of definitions: [merkle references](merkle_reference)
//! under dialog's types.
//!
//! Every definition is a struct, referenced as a map from field names to
//! values under the definition's own type, with an absent optional field left
//! out:
//!
//! - an attribute, under [`ATTRIBUTE`], maps `the` to the symbol of the
//!   relation it reads, `cardinality` to the symbol naming its cardinality
//!   (`one` or `many`), `as` to the entity naming its type and `among` to the
//!   values it lists;
//! - a concept, under [`CONCEPT`], maps each of its attributes, by the
//!   attribute's reference, to the field's options: `optional` when the field
//!   is optional and `conforms` to the reference of the concept its value must
//!   conform to.
//!
//! A definition's reference depends only on its parts' references, so a
//! concept is the same whether its attributes are embedded in it or linked
//! from it. Descriptions and field names are not part of any identity.
//!
//! A definition's entity is its type's name followed by its reference in
//! base58: `the:…`, `concept:…`.

use std::borrow::Cow;
use std::str::from_utf8;

use merkle_reference::{Reference, Type};

use crate::corpus::{Entity, Type as ValueType};

/// The type of attributes.
pub const ATTRIBUTE: Type = Type::from_reference(Reference::from_hex(
    "8654cfb1b79ccef0702baefb05368defe2aeda8aef53fe7dbafdac0ba215d2bd",
));
/// The type of concepts.
pub const CONCEPT: Type = Type::from_reference(Reference::from_hex(
    "83c8d8d08d8b9071503ed30243ed2e9cf60fdcdbb98367b8f4ea46702094c292",
));
/// The type of rules.
pub const RULE: Type = Type::from_reference(Reference::from_hex(
    "e7cea1a633767195582d0a3f84a5f2c5f3afd96b5c694dd647e8db1dd8cb5967",
));
/// The type of the absent value a wire form writes as unit or `None`.
pub const NULL: Type = Type::from_reference(Reference::from_hex(
    "345b62212fe549f6acc9e6de9270715fc98bb3d82fd2c0e1291bd84d569208ae",
));

/// The references of the field names definitions use, as `text:`, kept as
/// constants so that referencing a definition hashes no name.
pub(crate) mod field {
    use merkle_reference::Reference;

    /// `the`: the relations an attribute reads.
    pub(crate) const THE: Reference =
        Reference::from_hex("2314945186ce4ec32ab316d47bda2fcbe07c828d74e5c6bbb64f2bf4b75af4e2");
    /// `as`: the type an attribute declares.
    pub(crate) const AS: Reference =
        Reference::from_hex("2240668c6db6dabfff3e400bbc8376224209b067a2c991917ffde774797181cc");
    /// `pick`: the pick the release before this one hashed an attribute
    /// by, which [`migration`](crate::migration) reproduces.
    pub(crate) const PICK: Reference =
        Reference::from_hex("0f0d6b6545c99929aac5463ab8ad362a84bb0ada084aa06500a45ceafcb5d00f");
    /// `among`: the values an attribute lists.
    pub(crate) const AMONG: Reference =
        Reference::from_hex("d1e96125c25fead1a441f04f681c25cb095b08748fbabaf12b044ae4c0f65099");
    /// `cardinality`: how many claims an attribute's cell holds.
    pub(crate) const CARDINALITY: Reference =
        Reference::from_hex("53fe9dc362646cad45a9bbbb2833ee4836f2ff436a48d7ee953d3a53788894ea");
    /// `optional`: a concept field that may be absent.
    pub(crate) const OPTIONAL: Reference =
        Reference::from_hex("01eef36ab3d2ace67169e6676162fcfe9e313b226dcb4b7b892ff75fe99b5524");
    /// `conforms`: the concept a field's value conforms to.
    pub(crate) const CONFORMS: Reference =
        Reference::from_hex("d6199f32e1f4a2425c343376f9c6eed70104bb908225d3ff7aedaa3b180bf829");
    /// `in`: the layer a rule's field reads or writes in. Not part of an
    /// attribute's identity or a concept's, only of a rule's (see
    /// [`reference`](crate::rule::reference)).
    pub(crate) const IN: Reference =
        Reference::from_hex("959cac1d7ec5dd073b115a59c6eed46c9f9ee83c173e4c6347dc5d787e6f74f0");
    /// The boolean `true`.
    pub(crate) const TRUE: Reference =
        Reference::from_hex("e3cb54e243b031b0c67199ce21f399b77d32eebb1e598b5390acff770561a829");
}

/// The name a type has in the identity of what declares or holds it: its
/// entity (`text:`), but for a tuple and a list.
///
/// Builds of 0.6 from before the two were told apart called a tuple a
/// list, so a tuple keeps the name it was identified by and a list has one
/// of its own. A definition such a build wrote says `list` and reads as
/// one over lists: that is another definition than the one its entity
/// names, and it is set aside.
pub(crate) fn type_name(kind: ValueType) -> Cow<'static, str> {
    match kind {
        ValueType::Tuple => "composite:list".into(),
        ValueType::List => "composite-list:".into(),
        kind => kind.uri(),
    }
}

/// The entity `scheme` names a definition by: `scheme` followed by the
/// definition's reference in base58.
pub(crate) fn entity(scheme: &str, reference: Reference) -> Entity {
    let mut digits = [0; BASE58_DIGITS];
    let digits = base58(reference.as_bytes(), &mut digits);
    [scheme, digits]
        .concat()
        .parse()
        .expect("a scheme and base58 digits make a valid entity URI")
}

/// The most base58 digits 32 bytes take, rounded up to whole groups of
/// five.
const BASE58_DIGITS: usize = 45;

/// The base58 spelling of `bytes`, written into the end of `digits`: the
/// digits `base58::ToBase58` gives, a leading `1` for each leading zero
/// byte included.
///
/// Every query built from its description names its concept once, and a
/// general encoder, which divides byte by byte and digit by digit, took
/// some twelve thousand instructions to. A reference is always 32 bytes,
/// so this divides eight 32-bit limbs by 58^5, five digits at a time.
fn base58<'a>(bytes: &[u8; 32], digits: &'a mut [u8; BASE58_DIGITS]) -> &'a str {
    const ALPHABET: &[u8; 58] = b"123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz";
    const GROUP: u64 = 58u64.pow(5);

    let mut limbs = [0u32; 8];
    for (limb, bytes) in limbs.iter_mut().zip(bytes.as_chunks::<4>().0) {
        *limb = u32::from_be_bytes(*bytes);
    }
    // The first limb not yet divided down to zero.
    let mut first = 0;
    for group in digits.as_chunks_mut::<5>().0.iter_mut().rev() {
        while limbs.get(first) == Some(&0) {
            first += 1;
        }
        let mut rest = 0u64;
        for limb in &mut limbs[first..] {
            let value = (rest << 32) | u64::from(*limb);
            // The quotient fits: `rest` is under `GROUP`.
            *limb = (value / GROUP) as u32;
            rest = value % GROUP;
        }
        let mut rest = rest as u32;
        for digit in group.iter_mut().rev() {
            *digit = ALPHABET[(rest % 58) as usize];
            rest /= 58;
        }
    }
    let zeros = bytes.iter().take_while(|byte| **byte == 0).count();
    let padding = digits.iter().take_while(|digit| **digit == b'1').count();
    from_utf8(&digits[padding - zeros..]).expect("the base58 alphabet is ASCII")
}

/// The reference an entity of `scheme` names, if it is one.
pub(crate) fn parse(scheme: &str, uri: &str) -> Option<Reference> {
    let encoded = uri.strip_prefix(scheme)?;
    let bytes = base58::FromBase58::from_base58(encoded).ok()?;
    let bytes: [u8; 32] = bytes.try_into().ok()?;
    Some(Reference::from_bytes(bytes))
}

#[cfg(test)]
mod tests {
    use super::*;
    use dialog_corpus::identity::{BOOLEAN, TEXT};

    #[dialog_common::test]
    fn it_names_the_definition_types() {
        assert_eq!(Type::named("the:"), Ok(ATTRIBUTE));
        assert_eq!(Type::named("concept:"), Ok(CONCEPT));
        assert_eq!(Type::named("rule:"), Ok(RULE));
        assert_eq!(Type::named("null:"), Ok(NULL));
    }

    #[dialog_common::test]
    fn it_keeps_the_field_names_references() {
        for (name, reference) in [
            ("the", field::THE),
            ("as", field::AS),
            ("pick", field::PICK),
            ("among", field::AMONG),
            ("cardinality", field::CARDINALITY),
            ("optional", field::OPTIONAL),
            ("conforms", field::CONFORMS),
            ("in", field::IN),
        ] {
            assert_eq!(TEXT.reference_of(name.as_bytes()), reference, "{name}");
        }
        assert_eq!(BOOLEAN.reference_of(&[1]), field::TRUE);
    }

    /// The digits are the ones `base58` gives, which every stored
    /// definition is named by: over the edges (no leading zero byte, some,
    /// all; the largest value) and a thousand references.
    #[dialog_common::test]
    fn it_spells_a_reference_as_base58_does() {
        use base58::ToBase58;

        let mut cases = vec![[0; 32], [0xff; 32]];
        for at in 0..32 {
            for byte in [1, 57, 58, 0xff] {
                let mut lone = [0; 32];
                lone[at] = byte;
                cases.push(lone);
                let mut filled = [0; 32];
                filled[at..].fill(byte);
                cases.push(filled);
            }
        }
        cases.extend((0..1000u32).map(|n| *TEXT.reference_of(&n.to_le_bytes()).as_bytes()));
        for bytes in cases {
            let mut digits = [0; BASE58_DIGITS];
            assert_eq!(base58(&bytes, &mut digits), bytes.to_base58(), "{bytes:?}");
        }
    }

    /// Fixed references name fixed entities: what a stored definition is
    /// named by, spelled out so that no encoder can change it.
    #[dialog_common::test]
    fn it_names_fixed_references_by_fixed_entities() {
        for (reference, name) in [
            (
                Reference::from_hex(
                    "8654cfb1b79ccef0702baefb05368defe2aeda8aef53fe7dbafdac0ba215d2bd",
                ),
                "concept:A3Ne4m3A5euQsYeppFYya269PvfygWEyLuSmqQad8NA8",
            ),
            (
                Reference::from_hex(
                    "83c8d8d08d8b9071503ed30243ed2e9cf60fdcdbb98367b8f4ea46702094c292",
                ),
                "concept:9sS3EMQWH1g5ogiVNyu3jNhvYZau7fHJmRV5afJhasKo",
            ),
            (
                Reference::from_hex(
                    "0000000000000000000000000000000000000000000000000000000000000000",
                ),
                "concept:11111111111111111111111111111111",
            ),
            (
                Reference::from_hex(
                    "ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff",
                ),
                "concept:JEKNVnkbo3jma5nREBBJCDoXFVeKkD56V3xKrvRmWxFG",
            ),
            (
                Reference::from_hex(
                    "0000010202020202020202020202020202020202020202020202020202020202",
                ),
                "concept:11CiLozeguCA1swVEhydGX29b5RdmYB49Gni3ttgBT",
            ),
        ] {
            assert_eq!(entity("concept:", reference).as_str(), name);
        }
    }

    #[dialog_common::test]
    fn it_reads_back_the_entity_it_names() {
        let reference = TEXT.reference_of(b"x");
        let entity = entity("concept:", reference);
        assert_eq!(parse("concept:", entity.as_str()), Some(reference));
        assert_eq!(parse("the:", entity.as_str()), None);
    }
}
