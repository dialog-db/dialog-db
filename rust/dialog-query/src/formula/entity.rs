//! A formula that makes an entity from what a rule has bound.
//!
//! A rule that concludes a fact of an entity it did not read has to name
//! that entity: the row of a command it issues, a record it creates. The
//! name has to be the same wherever and whenever the rule fires on the
//! same bindings, so it is derived from them and nothing else.
//!
//! `entity/from` takes one record, the record of what the entity is:
//! `{"relation": "demo/toggle", "payload": {"item": ?item}}` names the
//! invocation of a command, `{"todo": ?task}` the todo a task makes. A
//! rule builds the record from what it has bound, as a map pattern where
//! the formula's `of` stands.
//!
//! `entity/derive` takes two values, and derives again from its result
//! to take in one more. The notation's `(:id domain …)` is one
//! derivation of the domain, as text, and the record of its parts, so
//! `(:id entity.from …)` is `entity/from` of that record.
//!
//! `layer/memory` derives nothing: it names the durable memory layer of
//! a name, `memory:<name>`, where the name is one a layer can be given,
//! so a rule can create a layer whose name a person typed.

use dialog_corpus::ValueDataType;
use dialog_effects::branch::invalid_name;
use merkle_reference::{Reference, Type};

use crate::corpus::Entity;
use crate::{Formula, Value, formula::Input, identity};

/// The type of derived entities, `id:`.
pub const ID: Type = Type::from_reference(Reference::from_hex(
    "8464fd649119523a5fd882eed8ce38f5fb024e9e2fd5a7da674c39840b446c52",
));

/// What every entity [`record`] derives is derived from first: the name
/// of the formula, as text.
pub const SEED: &str = "entity.from";

/// The entity derived from `of` with `with`: `id:` followed by the
/// base58 of the two values' references, as a list under [`ID`].
///
/// It is a function of the two values, so equal values name one entity
/// on every replica. Deriving again from the result takes in one more
/// value, and the order values are taken in is part of the name.
pub fn derive(of: &Value, with: &Value) -> Entity {
    identity::entity("id:", ID.list([of.reference(), with.reference()]))
}

/// The entity the record `of` names, or `None` when `of` is no map, is
/// empty, or holds a key that is not text.
///
/// The entity is derived from [`SEED`] with the record itself:
/// `derive(SEED, of)`, which takes in the record's own reference, the
/// identity a stored value has (a map from each key's reference to its
/// value's). Each key and each value is referenced apart, so no two
/// records share one by how their keys split into words, and the map
/// is independent of the order its entries were written in. So the
/// entity is a function of the record alone: one record names one
/// entity on every replica, and a record with another key or another
/// value names another.
pub fn record(of: &Value) -> Option<Entity> {
    let Value::Composite(composite) = of else {
        return None;
    };
    if !composite.is_map() || composite.is_empty() {
        return None;
    }
    if composite
        .key_types()
        .any(|kind| kind != ValueDataType::String)
    {
        return None;
    }
    Some(derive(&Value::String(SEED.to_string()), of))
}

/// Derive an entity from a record: `entity/from`.
#[derive(Debug, Clone, Formula)]
pub struct FromRecord {
    /// The record of what the entity is: a map whose keys are text.
    pub of: Value,
    /// The entity the record names.
    #[output]
    pub is: Entity,
}

impl FromRecord {
    /// The entity the record names; no row when `of` is no record with
    /// text keys (see [`record`]).
    pub fn compute(input: Input<Self>) -> Vec<Self> {
        match record(&input.of) {
            Some(is) => vec![FromRecord { of: input.of, is }],
            None => vec![],
        }
    }
}

/// Derive an entity from a value and one more: `entity/derive`.
#[derive(Debug, Clone, Formula)]
pub struct Derive {
    /// What the entity is derived from.
    pub of: Value,
    /// What it is derived with.
    pub with: Value,
    /// The entity.
    #[output]
    pub is: Entity,
}

impl Derive {
    /// The entity the two values name.
    pub fn compute(input: Input<Self>) -> Vec<Self> {
        let is = derive(&input.of, &input.with);
        vec![Derive {
            of: input.of,
            with: input.with,
            is,
        }]
    }
}

/// The scheme every durable memory layer is named under.
const MEMORY: &str = "memory:";

/// The durable memory layer of a name: `layer/memory`.
///
/// `memory:<name>`, where `name` is one a durable layer can be given, a
/// branch name ([`invalid_name`]): one path
/// segment of letters, digits, `.`, `_` and `-`, not empty and not
/// starting with `.`. Any other name, `../x`, `a/b`, `my list` or the
/// empty one (Base's, `memory:` itself), is no row, so a rule that
/// declares the layer it names declares only one the stack can build.
#[derive(Debug, Clone, Formula)]
pub struct MemoryLayer {
    /// The layer's name: `draft`.
    pub name: String,
    /// The layer, `memory:draft`.
    #[output(cost = 2)]
    pub is: Entity,
}

impl MemoryLayer {
    /// The layer `name` names; no row where it names none.
    pub fn compute(input: Input<Self>) -> Vec<Self> {
        if invalid_name(&input.name).is_some() {
            return vec![];
        }
        match format!("{MEMORY}{}", input.name).parse::<Entity>() {
            Ok(is) => vec![MemoryLayer {
                name: input.name,
                is,
            }],
            Err(_) => vec![],
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::corpus::Composite;

    fn map(entries: Vec<(&str, Value)>) -> Value {
        Value::Composite(
            Composite::map(
                entries
                    .into_iter()
                    .map(|(key, value)| (Value::String(key.into()), value)),
            )
            .expect("a map"),
        )
    }

    #[dialog_common::test]
    fn it_names_the_type_of_derived_entities() {
        assert_eq!(Type::named("id:"), Ok(ID));
    }

    #[dialog_common::test]
    fn it_derives_one_entity_from_equal_values() {
        let of = Value::String("command.add.todo".into());
        let with = Value::UnsignedInt(1);
        let entity = derive(&of, &with);
        assert!(entity.as_str().starts_with("id:"));
        assert_eq!(entity, derive(&of.clone(), &with.clone()));
    }

    /// The entity of a record is derived from the seed with the record
    /// itself, whatever order its entries were written in.
    #[dialog_common::test]
    fn it_derives_from_the_seed_and_the_record() {
        let relation = Value::Symbol("demo.grocery/toggle".parse().expect("a relation"));
        let item = Value::Entity("item:1".parse().expect("an entity"));
        let payload = map(vec![("item", item)]);
        let invocation = map(vec![
            ("relation", relation.clone()),
            ("payload", payload.clone()),
        ]);
        let reversed = map(vec![("payload", payload), ("relation", relation)]);
        let expected = derive(&Value::String("entity.from".into()), &invocation);
        assert_eq!(record(&invocation), Some(expected.clone()));
        assert_eq!(record(&reversed), Some(expected));
    }

    /// The derivation pinned by value: a change to it renames every
    /// entity a rule has derived, so it moves only on purpose.
    #[dialog_common::test]
    fn it_derives_these_entities_from_these_records() {
        let relation = Value::Symbol("demo.grocery/toggle".parse().expect("a relation"));
        let item = Value::Entity("item:1".parse().expect("an entity"));
        let invocation = map(vec![
            ("relation", relation),
            ("payload", map(vec![("item", item)])),
        ]);
        let spaced = map(vec![
            ("a b", Value::UnsignedInt(1)),
            ("c", Value::String("x".into())),
        ]);
        let split = map(vec![
            ("a", Value::UnsignedInt(1)),
            ("b c", Value::String("x".into())),
        ]);
        let entity = |of: &Value| record(of).expect("an entity").to_string();
        assert_eq!(
            [entity(&invocation), entity(&spaced), entity(&split)],
            [
                "id:DisnLkboqYCF1dmXdmRUtq4fE2aaJRVmpnFR4prgihLV",
                "id:H7m4JcoaVJK22qrd2XoTX13BU48sLryPD1o7R1inmeAY",
                "id:6H4sE7gVayUfFPTHBXqpwb5QTw6TL7i1Mk3XT9hDohDu",
            ]
        );
    }

    /// Keys are arbitrary text, so two records that split the same words
    /// differently between their keys are two records and name two
    /// entities: `{"a b": X, "c": Y}` is not `{"a": X, "b c": Y}`.
    #[dialog_common::test]
    fn it_derives_two_entities_from_records_whose_keys_split_alike() {
        let x = Value::UnsignedInt(1);
        let y = Value::UnsignedInt(2);
        let one = map(vec![("a b", x.clone()), ("c", y.clone())]);
        let other = map(vec![("a", x), ("b c", y)]);
        let one = record(&one).expect("an entity");
        let other = record(&other).expect("an entity");
        assert_ne!(one, other);
    }

    #[dialog_common::test]
    fn it_derives_another_entity_from_another_key_or_value() {
        let one = map(vec![("todo", Value::UnsignedInt(1))]);
        let other_value = map(vec![("todo", Value::UnsignedInt(2))]);
        let other_key = map(vec![("task", Value::UnsignedInt(1))]);
        let entity = record(&one).expect("an entity");
        assert_ne!(Some(entity.clone()), record(&other_value));
        assert_ne!(Some(entity), record(&other_key));
    }

    #[dialog_common::test]
    fn it_derives_nothing_from_what_is_no_record_with_text_keys() {
        assert_eq!(record(&Value::String("todo".into())), None);
        assert_eq!(record(&map(vec![])), None);
        let numbered = Value::Composite(
            Composite::map([(Value::UnsignedInt(1), Value::Boolean(true))]).expect("a map"),
        );
        assert_eq!(record(&numbered), None);
        let listed =
            Value::Composite(Composite::tuple([Value::String("todo".into())]).expect("a list"));
        assert_eq!(record(&listed), None);
    }

    #[dialog_common::test]
    fn it_computes_what_record_does() {
        let of = map(vec![("todo", Value::Boolean(true))]);
        let computed = FromRecord::compute(FromRecordInput { of: of.clone() });
        assert_eq!(computed.len(), 1);
        assert_eq!(Some(computed[0].is.clone()), record(&of));
        assert!(
            FromRecord::compute(FromRecordInput {
                of: Value::Boolean(true)
            })
            .is_empty()
        );
    }

    #[dialog_common::test]
    fn it_derives_another_entity_from_other_values_or_another_order() {
        let a = Value::String("a".into());
        let b = Value::String("b".into());
        assert_ne!(derive(&a, &b), derive(&b, &a));
        assert_ne!(derive(&a, &b), derive(&a, &Value::UnsignedInt(1)));
        // A value's type is part of it: the text and the entity that
        // read alike are not one value.
        let text = Value::String("todo:1".into());
        let entity = Value::Entity("todo:1".parse().expect("an entity"));
        assert_ne!(derive(&a, &text), derive(&a, &entity));
    }

    #[dialog_common::test]
    fn it_computes_what_derive_does() {
        let of = Value::String("seed".into());
        let with = Value::Boolean(true);
        let computed = Derive::compute(DeriveInput {
            of: of.clone(),
            with: with.clone(),
        });
        assert_eq!(computed.len(), 1);
        assert_eq!(computed[0].is, derive(&of, &with));
    }

    #[dialog_common::test]
    fn it_names_the_memory_layer_of_a_name_a_layer_can_have() {
        for name in ["draft", "Review-2", "q3_notes", "v1.0"] {
            let computed = MemoryLayer::compute(MemoryLayerInput { name: name.into() });
            assert_eq!(computed.len(), 1, "{name}");
            assert_eq!(
                computed[0].is,
                format!("memory:{name}")
                    .parse::<Entity>()
                    .expect("an entity")
            );
        }
    }

    #[dialog_common::test]
    fn it_names_no_layer_of_a_name_a_layer_cannot_have() {
        for name in [
            "",
            ".",
            "..",
            "../x",
            "a/b",
            "a\\b",
            ".hidden",
            "my draft",
            "a:b",
            "caf\u{e9}",
        ] {
            assert!(
                MemoryLayer::compute(MemoryLayerInput { name: name.into() }).is_empty(),
                "{name:?} names no layer"
            );
        }
        let long = "a".repeat(256);
        assert!(MemoryLayer::compute(MemoryLayerInput { name: long }).is_empty());
    }
}
