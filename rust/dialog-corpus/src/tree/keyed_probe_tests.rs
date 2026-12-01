//! What a probe of a keyed collection reads when its entity and its
//! value are both bound.
//!
//! A notebook holds its blocks as a sequence, `doc.block/<position>` of
//! the notebook is each block. A read such as
//! `{ this: ?notebook, block: { ?key: ?this } }` with the notebook and
//! the block both bound asks for one entry: which key the block sits
//! at. Its selector names the entity and the value exactly and the
//! attribute only as the domain's prefix. Every index range a scan
//! reads is checked entry by entry, so the entries inside the range
//! are what the probe reads, on any store: a tree visits them, an
//! in-memory layer returns them.

#[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use super::selector_range;
use crate::{Entity, Fact, NameShape, Selector, Value, fact_index_keys};
use dialog_search_tree::Manifest;

fn notebook(at: usize) -> Entity {
    format!("notebook:{at}").parse().expect("an entity")
}

fn block(notebook: usize, at: usize) -> Entity {
    format!("block:{notebook}-{at}").parse().expect("an entity")
}

/// Two notebooks of `size` blocks each, every block at a position of
/// its notebook's sequence.
fn facts(size: usize) -> Vec<Fact> {
    let mut facts = Vec::new();
    for owner in 0..2 {
        for at in 0..size {
            facts.push(Fact {
                the: format!("doc.block/N{at:05}").parse().expect("a relation"),
                of: notebook(owner),
                is: Value::Entity(block(owner, at)),
                cause: None,
            });
        }
    }
    facts
}

/// The entries of every index of `facts` the probe's range holds, and
/// the facts the probe matches among them.
fn probed(size: usize) -> (usize, usize) {
    let manifest = Manifest::default();
    let facts = facts(size);
    let selector = Selector::new()
        .the_starting_with("doc.block/")
        .with_name_shape(NameShape::Position)
        .of(notebook(0))
        .is(Value::Entity(block(0, size / 2)));
    let range = selector_range(&selector, &manifest);
    let mut read = 0;
    let mut matched = 0;
    for fact in &facts {
        let (entity, attribute, value) = fact_index_keys(fact, &manifest);
        let inside = [entity, attribute, value]
            .iter()
            .filter(|key| range.contains(key))
            .count();
        read += inside;
        if inside > 0 && fact.of == notebook(0) && fact.is == Value::Entity(block(0, size / 2)) {
            matched += 1;
        }
    }
    (read, matched)
}

/// The probe reads the entries its exact entity and value admit, not
/// the entity's whole collection: what it reads does not grow with the
/// collection.
#[dialog_common::test]
fn it_reads_one_entry_for_a_keyed_probe_with_entity_and_value_bound() {
    let (small, small_matched) = probed(128);
    let (large, large_matched) = probed(512);
    println!("keyed probe: {small} entries read at 128, {large} at 512");
    assert_eq!((small_matched, large_matched), (1, 1), "one entry matches");
    assert_eq!(
        small, large,
        "a probe with the entity and the value bound must not read the entity's \
         whole collection: {small} entries at 128, {large} at 512"
    );
}
