//! Test helpers for generating deterministic test data.

use crate::model::{decoded, encoded, scalar_bytes, steps};
use std::str::FromStr;

mod counting;
pub use counting::*;

use crate::{Entity, Fact, Relation, Value};
use anyhow::Result;
use base58::ToBase58;
use rand::{Rng, SeedableRng};
use rand_chacha::ChaCha8Rng;

/// Generate deterministic test data consisting of facts that reference a
/// specified number of [`Entity`]s.
pub fn generate_data(entity_count: usize) -> Result<Vec<Fact>> {
    let item_id_attribute = Relation::from_str("item/id")?;
    let item_name_attribute = Relation::from_str("item/name")?;
    let item_pointer_attribute = Relation::from_str("attribute/pointer")?;
    let back_reference_attribute = Relation::from_str("back/reference")?;
    let parent_attribute = Relation::from_str("relationship/parentOf")?;

    let mut rng = ChaCha8Rng::from_seed([0u8; 32]);
    let mut data = vec![];
    // TODO: Switch back when we update rand et al
    // SEE: https://github.com/dalek-cryptography/curve25519-dalek/issues/731
    // let mut make_entity = || Entity::from(rng.random::<[u8; 32]>());
    let mut make_entity = || {
        Entity::try_from(format!("entity:{}", rng.r#gen::<[u8; 32]>().to_base58()))
            .expect("Failed to generate random entity")
    };
    let mut last_entity: Option<Entity> = None;

    for i in 0..entity_count {
        let entity = make_entity();

        data.push(Fact {
            the: item_pointer_attribute.clone(),
            of: entity.clone(),
            is: Value::Symbol(parent_attribute.clone()),
        });

        data.push(Fact {
            the: item_id_attribute.clone(),
            of: entity.clone(),
            is: Value::UnsignedInt(i as u128),
        });

        data.push(Fact {
            the: item_name_attribute.clone(),
            of: entity.clone(),
            is: Value::String(format!("name{i}")),
        });

        if let Some(parent_entity) = last_entity {
            data.push(Fact {
                the: parent_attribute.clone(),
                of: entity.clone(),
                is: Value::Entity(parent_entity.clone()),
            });
        }

        data.push(Fact {
            the: back_reference_attribute.clone(),
            of: make_entity(),
            is: Value::Entity(entity.clone()),
        });

        last_entity = Some(entity);
    }

    Ok(data)
}

/// How many scalars this thread has decoded out of composites so far: a
/// test reads it before and after a read to say the read decoded only what
/// it returned.
pub fn composite_decodes() -> usize {
    decoded()
}

/// How many parts this thread has visited to write composites so far: a test
/// reads it before and after to say what making or reading one costs.
pub fn composite_steps() -> usize {
    steps()
}

/// How many bytes of scalars this thread has looked at to write composites so
/// far, to copy or to compare them, each once for each time: a test reads it
/// before and after to say that a scalar named many times is read once.
pub fn composite_scalar_bytes() -> usize {
    scalar_bytes()
}

/// How many bytes this thread has encoded composites into so far: a test
/// reads it before and after a write to say the write encoded each part once.
pub fn composite_bytes_encoded() -> usize {
    encoded()
}
