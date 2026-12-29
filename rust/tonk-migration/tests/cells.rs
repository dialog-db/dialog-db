//! What the cells of a space's notebooks become.

use tonk_migration::{Cell, Converted, Kept, Origin, Space, convert};

/// The space of `tests/views.rs`, a plant with a name and more, and a cell.
fn cell(source: &str) -> Result<Converted, Kept> {
    let mut space: Space =
        serde_json::from_str(include_str!("stores/plants.json")).expect("a space");
    space.names.insert("rose".into(), "p:1".into());
    space.cells.insert(
        "id:note/1".into(),
        Cell {
            source: source.into(),
        },
    );
    convert(&space)
        .into_iter()
        .find(|outcome| matches!(outcome.of, Origin::Cell(..)))
        .expect("an outcome of the cell")
        .result
}

fn asked(query: &str) -> Result<String, Kept> {
    let converted = cell(&format!("```dialog-yaml\n{query}\n```"))?;
    let text = converted.text;
    let text = text.strip_prefix("```clojure\n").expect("a fence");
    Ok(text.strip_suffix("\n```").expect("a fence").to_string())
}

/// Each was asked of tonk 0.9.5 and of 0.6 over the same three plants, and
/// both found the same ones.
#[test]
fn it_converts_a_query() {
    for (old, new) in [
        (
            "plant:",
            "(select (?this :pets/plant _)\n        (?this :plant/tag* ?tag :in _))",
        ),
        (
            "plant:\n  this: ?p\n  name: ?n # its name",
            "(select (?p :pets/plant {:name ?n}))",
        ),
        (
            "plant: { this: ?p, name: \"Fern\", done: ?d }",
            "(select (?p :pets/plant {:done (option ?d) :name \"Fern\"}))",
        ),
        (
            "plant:\n  this: ?p\n  count: 3",
            "(select (?p :pets/plant {:count 3}))",
        ),
        (
            "plant:\n  this: p:2\n  name: ?n\n  tag: ?t",
            "(select (p:2 :pets/plant {:name ?n})\n        (p:2 :plant/tag* ?t :in _))",
        ),
        (
            "plant:\n  this: rose\n  note: _",
            "(select (p:1 :pets/plant _))",
        ),
        (
            "plant:\n  this: ?a\n  name: ?n\n---\nplant:\n  this: ?b\n  name: ?n",
            "(select (?a :pets/plant {:name ?n})\n        (?b :pets/plant {:name ?n}))",
        ),
        (
            "xyz.pets.plant:\n  this: ?p\n  name: 'Rose'",
            "(select (?p :plant/name \"Rose\" :in _))",
        ),
        (
            "concept:",
            "(select (?this :syntax `(concept _ :the _ :as _)))",
        ),
    ] {
        assert_eq!(asked(old).as_deref(), Ok(new), "{old}");
    }
}

#[test]
fn it_keeps_what_is_around_a_cell() {
    let text = cell(
        "# Plants\n\n~~~js\nplant:\n~~~\n\n````dialog live\nplant:\n````\n\nAll of them: `dialog`.\n",
    );
    assert_eq!(
        text.expect("a text").text,
        "# Plants\n\n~~~js\nplant:\n~~~\n\n````clojure live\n(select (?this :pets/plant _)\n        (?this :plant/tag* ?tag :in _))\n````\n\n\
         All of them: `dialog`.\n"
    );
}

#[test]
fn it_keeps_a_cell_it_can_not_say() {
    let said = |said: &str| Kept::NoCounterpart { said: said.into() };
    let missing = |name: &str| Kept::Missing { name: name.into() };
    let unreadable = |found: &str| Kept::Unreadable {
        found: found.into(),
    };
    for (old, kept) in [
        (
            "plant:\n  this: ?p\nplant!:\n  this: ?p\n  name: \"x\"",
            said("a cell that writes, `plant!`, which was never run"),
        ),
        ("water:", said("a query of a command, `water`")),
        (
            "concept:\n  description: ?d",
            said("a query of the fields of a `concept`"),
        ),
        ("tree:", missing("tree")),
        ("plant:\n  color: ?c", missing("color of xyz.pets/plant")),
        ("plant:\n  name: fern", missing("fern")),
        ("plant:\n  this:\n    salt: 1", unreadable("this:")),
        ("plant:\n  this: {a: 1}", unreadable("this: {a: 1}")),
        ("still typing", unreadable("still typing")),
        ("plant:\n  count: 1.5", said("`1.5` for a field of natural")),
    ] {
        assert_eq!(asked(old), Err(kept), "{old}");
    }
}

/// A block is a person's text, and anything may stand in it.
#[test]
fn it_reads_anything() {
    for text in [
        "```dialog",
        "```dialog\né:",
        "```dialog\n'",
        "```dialog\né: 'é",
        "``` ",
        "~~~",
        "```dialog\nplant: {",
        "```dialog\nplant: {,}",
        "```dialog\nplant: { é: \"",
        "```dialog\n#",
        "```dialog\nplant:\n  name: '",
        "```dialog\nplant:\n  name: \"",
        "é```dialog",
    ] {
        let _ = cell(text);
    }
}
