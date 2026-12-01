use dialog_capability::identity::Entity;
fn main() {
    let mut decoded = 0; let mut refused = 0; let mut lengths = std::collections::BTreeMap::new();
    for _ in 0..1000 {
        let entity = Entity::new().expect("an entity");
        *lengths.entry(entity.as_str().len()).or_insert(0) += 1;
        match dialog_capability::history::ed25519_key_of(entity.as_str()) {
            Ok(_) => decoded += 1,
            Err(_) => refused += 1,
        }
    }
    println!("Entity::new() x1000: decodes as an ed25519 did:key: {decoded}, refused: {refused}; lengths: {lengths:?}");
    let sample = Entity::new().expect("an entity");
    println!("sample: {}", sample.as_str());
}
