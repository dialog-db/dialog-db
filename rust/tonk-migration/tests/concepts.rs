//! What the concepts, commands and rules of a space become.

use std::collections::BTreeMap;

use serde_json::json;
use tonk_migration::{Attribute, Concept, Kept, Origin, Rule, Space, convert, moved};

fn space(text: &str) -> Space {
    serde_json::from_str(text).expect("a space")
}

fn text(space: &Space) -> String {
    convert(space)
        .into_iter()
        .map(|outcome| outcome.result.expect("a text").text)
        .collect()
}

/// The space that tonk 0.9.5, on Dialog 0.5.0, wrote of a document with four
/// concepts, two commands and four rules. The text was applied to 0.6, and
/// after the same facts and the same commands both held the same.
#[test]
fn it_converts_a_space() {
    let space = space(include_str!("stores/pets.json"));
    assert_eq!(text(&space), include_str!("stores/pets.clj"));
}

/// A build of 0.6 stores a rule's effects under `induce`, and 0.5.0 under
/// `assert!` and `retract!`, with `pick: all:` for a relation of many values.
#[test]
fn it_reads_both_forms_of_a_stored_rule() {
    let new = space(include_str!("stores/pets-6.json"));
    let mut old = new.clone();
    for rule in old.rules.values_mut() {
        let source = rule.source.to_string();
        let source = source.replace(r#""cardinality":"many""#, r#""pick":"all:""#);
        let mut source: serde_json::Value = serde_json::from_str(&source).expect("json");
        let effects = source["rule"]["induce"].take();
        let body = source["rule"].as_object_mut().expect("a body");
        body.remove("induce");
        for (name, writes) in effects.as_object().expect("effects") {
            body.insert(format!("{name}!"), json!({"with": writes}));
        }
        rule.source = source;
    }
    assert_ne!(old, new);
    assert_eq!(text(&old), text(&new));
}

/// What does not decode is said, and the rest of the space is converted.
#[test]
fn it_says_what_does_not_decode() {
    let mut space = space(include_str!("stores/plants.json"));
    let plant = space.names["plant"].clone();
    space.unreadable = BTreeMap::from([
        (plant.clone(), "a type of 9 bytes".into()),
        ("rule:broken".into(), "no CBOR".into()),
    ]);
    let kept: Vec<(Origin, Kept)> = convert(&space)
        .into_iter()
        .filter_map(|outcome| Some((outcome.of, outcome.result.err()?)))
        .collect();
    let said = |found: &str| Kept::Unreadable {
        found: found.into(),
    };
    assert_eq!(kept.len(), 10);
    assert_eq!(kept[0], (Origin::Concept(plant), said("a type of 9 bytes")));
    let facets = kept[1..9].iter();
    assert!(facets.clone().all(|(of, _)| matches!(of, Origin::View(..))));
    assert!(
        facets
            .clone()
            .all(|(_, kept)| *kept == said("a type of 9 bytes"))
    );
    assert_eq!(
        kept[9],
        (Origin::Rule("rule:broken".into()), said("no CBOR"))
    );
    assert_eq!(
        convert(&space)
            .iter()
            .filter(|outcome| outcome.result.is_ok())
            .count(),
        1
    );
}

fn one(kind: &str, command: bool, rule: serde_json::Value) -> Space {
    Space {
        names: BTreeMap::from([("ring".into(), "concept:ring".into())]),
        concepts: BTreeMap::from([(
            "concept:ring".into(),
            Concept {
                command,
                fields: BTreeMap::from([("bell".into(), "the:bell".into())]),
                ..Concept::default()
            },
        )]),
        attributes: BTreeMap::from([(
            "the:bell".into(),
            Attribute {
                id: "xyz.door.ring/bell".into(),
                kind: kind.into(),
                pick: "last:".into(),
                ..Attribute::default()
            },
        )]),
        rules: BTreeMap::from([(
            "rule:ring".into(),
            Rule {
                source: json!({"format": 3, "rule": rule}),
                description: None,
            },
        )]),
        ..Space::default()
    }
}

/// A rule 0.6 has no counterpart for is kept by itself: its command is
/// converted, and nothing is said to take the rule's place.
#[test]
fn it_keeps_a_rule_it_can_not_say() {
    let rule = json!({
        "when": [
            {"assert": {"with": {"#0": {"the": "xyz.door.ring/bell", "as": "entity:"}}},
             "where": {"#0": {"?": {"name": "this"}}, "this": {"?": {}}}},
            {"assert": "tree/span", "where": {"of": {"?": {"name": "this"}}}}],
        "assert!": {"with": {"~0": {"the": "xyz.door.bell/rung", "as": "boolean:"}}}
    });
    let outcomes = convert(&one("entity:", true, rule));
    assert_eq!(outcomes.len(), 2);
    let command = outcomes[0].result.as_ref().expect("the command");
    assert_eq!(
        command.text,
        "(concept :door/ring :the xyz.door/ring :as {:bell entity})\n"
    );
    assert!(command.replaces.is_empty());
    assert_eq!(outcomes[1].of, Origin::Rule("rule:ring".into()));
    assert!(
        matches!(&outcomes[1].result, Err(Kept::NoCounterpart { said }) if said.contains("tree/span"))
    );
}

/// A rule that reads no command is moved by Dialog's own migration.
#[test]
fn it_leaves_a_rule_that_reads_no_command() {
    let rule = json!({
        "when": [{"assert": {"with": {"#0": {"the": "xyz.door.ring/bell", "as": "entity:"}}},
                  "where": {"#0": {"?": {"name": "~0"}}, "this": {"?": {"name": "this"}}}}],
        "deduce": {"with": {"~0": {"the": "xyz.door.bell/door", "as": "entity:"}}}
    });
    let outcomes = convert(&one("entity:", false, rule));
    assert_eq!(outcomes.len(), 1);
    assert_eq!(outcomes[0].of, Origin::Concept("concept:ring".into()));
}

#[test]
fn it_keeps_a_concept_with_a_type_it_does_not_know() {
    let outcomes = convert(&one("moment:", false, json!({})));
    assert!(
        matches!(&outcomes[0].result, Err(Kept::NoCounterpart { said }) if said.contains("moment:"))
    );

    let mut space = one("entity:", false, json!({}));
    space.attributes.clear();
    let outcomes = convert(&space);
    assert!(matches!(&outcomes[0].result, Err(Kept::Missing { name }) if name == "the:bell"));
}

/// What tonk's own library wrote is read and not converted.
#[test]
fn it_gives_no_outcome_for_the_library() {
    let mut space = space(include_str!("stores/pets.json"));
    space.library = space
        .concepts
        .keys()
        .chain(space.rules.keys())
        .chain(space.attributes.keys())
        .cloned()
        .collect();
    assert!(convert(&space).is_empty());
}

/// A field that a person gave a command of tonk's is no field of the one that
/// is sent now, and the report says so.
#[test]
fn it_names_a_field_given_to_a_command_of_the_library() {
    let mut space = one("entity:", false, json!({}));
    for concept in space.concepts.values_mut() {
        concept.command = true;
    }
    space.library = space.concepts.keys().cloned().collect();
    let outcomes = convert(&space);
    let [outcome] = &outcomes[..] else {
        panic!("one field: {outcomes:?}");
    };
    assert_eq!(outcome.of, Origin::Attribute("the:bell".into()));
    assert!(matches!(outcome.result, Err(Kept::NoCounterpart { .. })));
    space.library.extend(space.attributes.keys().cloned());
    assert_eq!(convert(&space), []);
}

/// A route names its page by the page's address, and 0.6 finds a page by its
/// relation. A page of a person's own, at an address they gave it, is named
/// by the relation too; one of the library's that kept its address is not.
#[test]
fn it_names_a_page_with_an_address_of_its_own() {
    let mut space = space(include_str!("stores/plants.json"));
    let plant = space.names["plant"].clone();
    let relation = moved(&space)[&plant].clone();
    let concept = space.concepts[&plant].clone();
    space.concepts.insert("id:notes/page".into(), concept);
    space.names.insert("plant".into(), "id:notes/page".into());
    let own = moved(&space);
    assert_eq!(own["id:notes/page"], relation);
    space.library.insert("id:notes/page".into());
    assert!(!moved(&space).contains_key("id:notes/page"));
}

/// Tonk's new library has concepts by these names, and a page of 0.5 has them
/// in its address: a person's own is called another way, so that both stand.
#[test]
fn it_leaves_the_names_of_tonks_pages_to_the_library() {
    for name in ["issue", "table", "notebook"] {
        let space: Space = serde_json::from_value(json!({
            "names": {name: "concept:own"},
            "concepts": {"concept:own": {"fields": {"note": "the:note"}}},
            "attributes": {"the:note": {"id": format!("xyz.tonk.{name}/note"), "kind": "text"}},
        }))
        .expect("a space");
        let own = format!(":xyz.tonk/{name}-own");
        assert_eq!(moved(&space)["concept:own"], own);
        assert!(text(&space).contains(&format!(" :the {} ", &own[1..])));
    }
}
