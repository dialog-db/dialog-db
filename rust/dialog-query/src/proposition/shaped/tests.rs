#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::collections::BTreeSet;
use std::mem::discriminant;

use serde_json::{Value as Json, json};

use crate::error::TypeError;
use crate::proposition::Proposition;
use crate::rule::body;
use crate::rule::{DeduceDescriptor, DeductiveRule, InduceDescriptor, InductiveRule};
use crate::types::Any;
use crate::{Entity, Term};

/// A renaming of a rule's variables.
type Renaming = Box<dyn Fn(&str) -> String>;

fn var(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

fn text(value: &str) -> Json {
    json!({ "text:": value })
}

/// A map pattern of `entries`, the rest taken by `rest` when given.
fn map(entries: &[(&str, Json)], rest: Option<Json>) -> Json {
    let entries: Vec<Json> = entries
        .iter()
        .map(|(key, pattern)| json!([text(key), pattern]))
        .collect();
    let mut within = json!({ "map": entries });
    if let Some(rest) = rest {
        within["..."] = rest;
    }
    json!({ "match": within })
}

/// A read of `the` about `of` holding `is`.
fn read(the: &str, of: Json, is: Json) -> Json {
    json!({
        "assert": { "the": { "symbol:": the }, "cardinality": "many" },
        "where": { "of": of, "is": is }
    })
}

/// A read of the entries of the dictionary `domain` about `of`, each
/// under `key`.
fn keyed(domain: &str, of: Json, key: Json, is: Json) -> Json {
    json!({
        "assert": { "the": { "domain": domain, "keyed": "dictionary" }, "cardinality": "many" },
        "where": { "of": of, "is": is, "key": key }
    })
}

/// A write of `the` about `of` holding `is`.
fn write(the: &str, of: Json, is: Json) -> Json {
    json!({ "attribute": { "the": the, "cardinality": "many" }, "of": of, "is": is })
}

fn deduce(when: Vec<Json>, writes: Vec<Json>) -> Json {
    json!({ "deduce": writes, "when": when })
}

fn induce(when: Vec<Json>, assert: Vec<Json>, retract: Vec<Json>) -> Json {
    let mut head = serde_json::Map::new();
    if !assert.is_empty() {
        head.insert("assert".into(), Json::Array(assert));
    }
    if !retract.is_empty() {
        head.insert("retract".into(), Json::Array(retract));
    }
    json!({ "induce": head, "when": when })
}

/// A rule reading a record whose members it takes apart.
fn record_read() -> Json {
    deduce(
        vec![read(
            "app/item",
            var("x"),
            map(
                &[("title", var("t")), ("done", var("d"))],
                Some(var("rest")),
            ),
        )],
        vec![
            write("app/title", var("x"), var("t")),
            write("app/done", var("x"), var("d")),
            write("app/other", var("x"), var("rest")),
        ],
    )
}

/// A rule deriving an entity from a record it builds.
fn record_formula() -> Json {
    deduce(
        vec![
            read("app/item", var("x"), var("name")),
            json!({
                "assert": "entity/from",
                "where": {
                    "of": map(&[
                        ("relation", json!({ "symbol:": "app/toggle" })),
                        ("payload", json!({ "map": [[text("item"), var("x")], [text("name"), var("name")]] })),
                    ], None),
                    "is": var("e")
                }
            }),
        ],
        vec![write("app/of", var("e"), var("x"))],
    )
}

/// A rule writing a record of what it reads.
fn record_write() -> Json {
    deduce(
        vec![
            read("app/name", var("x"), var("n")),
            read("app/done", var("x"), var("d")),
        ],
        vec![write(
            "app/view",
            var("x"),
            map(&[("name", var("n")), ("done", var("d"))], None),
        )],
    )
}

/// A rule retracting whatever a cell holds.
fn retract_cell() -> Json {
    induce(
        vec![read("app/clear", var("cmd"), var("x"))],
        vec![write("app/cleared", var("x"), json!(true))],
        vec![write("app/tag", var("x"), json!({ "?": {} }))],
    )
}

/// A rule reading a dictionary's entries by key.
fn keyed_read() -> Json {
    deduce(
        vec![keyed("app.list", var("list"), var("k"), var("item"))],
        vec![
            write("app/entry", var("list"), var("item")),
            write("app/key", var("item"), var("k")),
        ],
    )
}

/// The stored body and identity of `rule`.
fn stored(rule: &Json) -> (Vec<u8>, Entity) {
    if rule.get("deduce").is_some() {
        let descriptor: DeduceDescriptor = serde_json::from_value(rule.clone())
            .unwrap_or_else(|error| panic!("{rule}: reads: {error}"));
        let rule = descriptor
            .compile()
            .unwrap_or_else(|error| panic!("compiles: {error}"));
        (rule.encode(), rule.this())
    } else {
        let descriptor: InduceDescriptor = serde_json::from_value(rule.clone())
            .unwrap_or_else(|error| panic!("{rule}: reads: {error}"));
        let rule = descriptor
            .compile()
            .unwrap_or_else(|error| panic!("compiles: {error}"));
        (rule.encode(), rule.this())
    }
}

/// `json` with every variable renamed by `rename`.
fn renamed(json: &Json, rename: &dyn Fn(&str) -> String) -> Json {
    match json {
        Json::Object(object) => {
            if let Some(Json::Object(variable)) = object.get("?")
                && let Some(Json::String(name)) = variable.get("name")
            {
                let mut variable = variable.clone();
                variable.insert("name".into(), Json::String(rename(name)));
                return json!({ "?": variable });
            }
            Json::Object(
                object
                    .iter()
                    .map(|(key, value)| (key.clone(), renamed(value, rename)))
                    .collect(),
            )
        }
        Json::Array(items) => Json::Array(items.iter().map(|item| renamed(item, rename)).collect()),
        other => other.clone(),
    }
}

/// The names of every variable `json` holds.
fn names(json: &Json, into: &mut BTreeSet<String>) {
    match json {
        Json::Object(object) => {
            if let Some(Json::Object(variable)) = object.get("?")
                && let Some(Json::String(name)) = variable.get("name")
            {
                into.insert(name.clone());
            }
            object.values().for_each(|value| names(value, into));
        }
        Json::Array(items) => items.iter().for_each(|item| names(item, into)),
        _ => {}
    }
}

/// `json` with the entries of every map pattern given in reverse.
fn reversed_maps(json: &Json) -> Json {
    match json {
        Json::Object(object) => Json::Object(
            object
                .iter()
                .map(|(key, value)| {
                    let value = match (key.as_str(), value) {
                        ("map", Json::Array(entries)) => {
                            Json::Array(entries.iter().rev().map(reversed_maps).collect())
                        }
                        _ => reversed_maps(value),
                    };
                    (key.clone(), value)
                })
                .collect(),
        ),
        Json::Array(items) => Json::Array(items.iter().map(reversed_maps).collect()),
        other => other.clone(),
    }
}

/// Every order of `items`.
fn permutations(items: &[Json]) -> Vec<Vec<Json>> {
    if items.len() <= 1 {
        return vec![items.to_vec()];
    }
    let mut every = Vec::new();
    for at in 0..items.len() {
        let mut rest = items.to_vec();
        let first = rest.remove(at);
        for mut tail in permutations(&rest) {
            tail.insert(0, first.clone());
            every.push(tail);
        }
    }
    every
}

/// Every way of writing `rule` this proof writes it: each order of its
/// premises and of each list of writes, every map pattern's entries
/// given forward or reversed, and its variables under their names, each
/// swapped with the next in name order (a rotation, so no name keeps its
/// place), and each with a suffix.
fn spellings(rule: &Json) -> Vec<Json> {
    let mut all = BTreeSet::new();
    names(rule, &mut all);
    let all: Vec<String> = all.into_iter().collect();
    let rotated = {
        let all = all.clone();
        move |name: &str| {
            let at = all.iter().position(|known| known == name).unwrap_or(0);
            all[(at + 1) % all.len()].clone()
        }
    };
    let renamings: Vec<Renaming> = vec![
        Box::new(|name: &str| name.to_string()),
        Box::new(rotated),
        Box::new(|name: &str| format!("{name}_again")),
    ];
    let mut every = Vec::new();
    for rename in &renamings {
        for maps in [false, true] {
            let mut rule = renamed(rule, rename.as_ref());
            if maps {
                rule = reversed_maps(&rule);
            }
            let when: Vec<Json> = rule["when"].as_array().cloned().unwrap_or_default();
            for when in permutations(&when) {
                let mut spelled = rule.clone();
                spelled["when"] = Json::Array(when);
                for list in ["deduce", "assert", "retract"] {
                    let place = match list {
                        "deduce" => spelled.get_mut("deduce"),
                        _ => spelled
                            .get_mut("induce")
                            .and_then(|head| head.get_mut(list)),
                    };
                    if let Some(Json::Array(writes)) = place {
                        writes.reverse();
                    }
                }
                every.push(spelled);
            }
        }
    }
    every
}

/// Every spelling of each rule holding a pattern in a cell, a blank a
/// retraction takes a cell by, or a key is one rule: one identity and
/// one stored body, whatever order its premises, writes and map members
/// were given in and whatever its variables are named, a swap of two
/// names included. The labelling reads where a variable stands, not
/// what it is called.
#[dialog_common::test]
fn it_stores_one_rule_for_every_spelling_of_a_rule_holding_a_pattern() {
    for (name, rule) in [
        ("record read", record_read()),
        ("record formula", record_formula()),
        ("record write", record_write()),
        ("retract cell", retract_cell()),
        ("keyed read", keyed_read()),
    ] {
        let (bytes, entity) = stored(&rule);
        for spelled in spellings(&rule) {
            let (other_bytes, other_entity) = stored(&spelled);
            assert_eq!(other_entity, entity, "{name}: one identity for {spelled}");
            assert_eq!(other_bytes, bytes, "{name}: one body for {spelled}");
        }
    }
}

/// Two rules that differ only in a pattern are two rules: a member's
/// key, a member left out, a rest taken or not, a constant member, and
/// two members' variables swapped.
#[dialog_common::test]
fn it_tells_apart_rules_that_differ_only_in_a_pattern() {
    let rule = |pattern: Json| {
        deduce(
            vec![read("app/item", var("x"), pattern)],
            vec![
                write("app/title", var("x"), var("t")),
                write("app/done", var("x"), var("d")),
            ],
        )
    };
    let variants = [
        map(&[("title", var("t")), ("done", var("d"))], None),
        map(&[("title", var("t")), ("finished", var("d"))], None),
        map(
            &[("title", var("t")), ("done", var("d"))],
            Some(json!({ "?": {} })),
        ),
        map(
            &[
                ("title", var("t")),
                ("done", var("d")),
                ("pinned", json!(true)),
            ],
            None,
        ),
        map(&[("title", var("d")), ("done", var("t"))], None),
    ];
    let identities: BTreeSet<Entity> = variants
        .iter()
        .map(|pattern| stored(&rule(pattern.clone())).1)
        .collect();
    assert_eq!(
        identities.len(),
        variants.len(),
        "each pattern its own rule"
    );
    // A write building a record differs from one building another.
    let built = |pattern: Json| {
        deduce(
            vec![
                read("app/name", var("x"), var("n")),
                read("app/done", var("x"), var("d")),
            ],
            vec![write("app/view", var("x"), pattern)],
        )
    };
    assert_ne!(
        stored(&built(map(&[("name", var("n")), ("done", var("d"))], None))).1,
        stored(&built(map(&[("name", var("d")), ("done", var("n"))], None))).1,
    );
}

/// A rule holding a pattern in a cell stores it there, in the cell, and
/// reads back as the rule it was: the stored body's premise holds the
/// pattern under `is` (no equality beside it), and the rule read back
/// shows the premise and the write as they were written.
#[dialog_common::test]
fn it_stores_a_pattern_in_the_cell_it_was_written_in() {
    for rule in [
        record_read(),
        record_formula(),
        record_write(),
        keyed_read(),
    ] {
        let descriptor: DeduceDescriptor = serde_json::from_value(rule.clone()).expect("reads");
        let compiled = descriptor.clone().compile().expect("compiles");
        let back = DeductiveRule::read(&compiled.encode()).expect("reads back");
        assert_eq!(back.this(), compiled.this());
        let canonical = serde_json::to_value(back.canonical_descriptor()).expect("spells");
        let when = canonical["when"].as_array().expect("premises");
        assert_eq!(
            when.len(),
            rule["when"].as_array().map_or(0, Vec::len),
            "member for member: {canonical}"
        );
        assert!(
            when.iter().all(|premise| premise["assert"] != json!("==")),
            "no equality beside a cell: {canonical}"
        );
        let shown = back.definition().expect("a rule of writes");
        assert_eq!(shown.deduce.when.len(), descriptor.deduce.when.len());
        assert_eq!(shown.deduce.assert.len(), descriptor.deduce.assert.len());
        for (shown, written) in shown.deduce.when.iter().zip(&descriptor.deduce.when) {
            assert_eq!(
                discriminant(shown),
                discriminant(written),
                "{shown} is the premise {written} was"
            );
        }
    }
    let descriptor: InduceDescriptor = serde_json::from_value(retract_cell()).expect("reads");
    let compiled = descriptor.compile().expect("compiles");
    let back = InductiveRule::read(&compiled.encode()).expect("reads back");
    let shown = back.descriptor().induce;
    assert_eq!(shown.when.len(), 1, "no read added for the retraction");
    assert!(
        shown.retract[0].retracts_cell(),
        "the retraction keeps its blank"
    );
}

/// A shaped premise spells as stored bytes and as JSON and reads back as
/// the premise it was, to the same bytes.
#[dialog_common::test]
fn it_reads_back_a_shaped_premise_from_its_spelling() {
    let premises = [
        read(
            "app/item",
            var("x"),
            map(&[("title", var("t"))], Some(json!({ "?": {} }))),
        ),
        keyed("app.list", var("list"), var("k"), var("item")),
        keyed("app.list", var("list"), text("first"), var("item")),
        record_formula()["when"][1].clone(),
    ];
    for json in premises {
        let proposition: Proposition = serde_json::from_value(json.clone())
            .unwrap_or_else(|error| panic!("{json}: reads: {error}"));
        assert!(
            matches!(proposition, Proposition::Shaped(_)),
            "{json}: shaped"
        );
        let spelled = serde_json::to_value(&proposition).expect("spells");
        let again: Proposition = serde_json::from_value(spelled.clone()).expect("reads again");
        assert_eq!(again, proposition, "{json}: reads back as it was");
        assert_eq!(serde_json::to_value(&again).expect("spells again"), spelled);
        let bytes = serde_ipld_dagcbor::to_vec(&proposition).expect("spells");
        let read: Proposition = serde_ipld_dagcbor::from_slice(&bytes).expect("reads back");
        assert_eq!(read, proposition);
        assert_eq!(
            serde_ipld_dagcbor::to_vec(&read).expect("spells again"),
            bytes
        );
    }
    // A read of a relation holding a term in every cell is the engine's
    // own read, as it was.
    let plain: Proposition =
        serde_json::from_value(read("app/item", var("x"), var("v"))).expect("reads");
    assert!(matches!(plain, Proposition::Attribute(_)));
}

/// What a read by key or a pattern in a cell cannot say is refused as it
/// is read: a key over a relation, a collection with no key, a key that
/// is no text, a constant key of the wrong shape, and a pattern an
/// optional read would have to take apart.
#[dialog_common::test]
fn it_refuses_a_shaped_read_no_premise_can_make() {
    let mut optional = read("app/item", var("x"), map(&[("a", var("a"))], None));
    optional["assert"]["optional"] = json!(true);
    for json in [
        json!({
            "assert": { "the": { "symbol:": "app/item" }, "cardinality": "many" },
            "where": { "of": var("x"), "is": var("v"), "key": var("k") }
        }),
        json!({
            "assert": { "the": { "domain": "app.list", "keyed": "dictionary" }, "cardinality": "many" },
            "where": { "of": var("x"), "is": map(&[("a", var("a"))], None) }
        }),
        keyed("app.list", var("list"), json!(3), var("item")),
        json!({
            "assert": { "the": { "domain": "app.list", "keyed": "sequence" }, "cardinality": "many" },
            "where": { "of": var("x"), "is": var("v"), "key": text("not-a-position") }
        }),
        optional,
    ] {
        assert!(
            serde_json::from_value::<Proposition>(json.clone()).is_err(),
            "{json}: refused"
        );
    }
}

/// A key that says it is of a type holding no text is refused where the read
/// is made, naming the key and the collection, in a rule and in an effect
/// (#2712). One that says it is a text, or one of several types with text
/// among them, compiles.
#[dialog_common::test]
fn it_refuses_a_named_key_that_is_no_text() {
    let key = |types: Json| json!({ "?": { "name": "k", "type": { "type": types } } });
    let rules = |key: &Json| {
        let entry = keyed("app.list", var("list"), key.clone(), var("item"));
        [
            deduce(
                vec![entry.clone()],
                vec![write("app/first", var("list"), var("k"))],
            ),
            induce(
                vec![entry],
                vec![write("app/first", var("list"), var("k"))],
                vec![],
            ),
        ]
    };
    for types in [json!({ "entity": {} }), json!({ "bytes": {} })] {
        let key = key(types);
        let refused = serde_json::from_value::<Proposition>(keyed(
            "app.list",
            var("list"),
            key.clone(),
            var("item"),
        ));
        let said = refused.expect_err("refused").to_string();
        assert!(
            said.contains("the key of an entry of") && said.contains("app.list"),
            "{said}"
        );
        let [deduced, induced] = rules(&key);
        let deduced = serde_json::from_value::<DeduceDescriptor>(deduced);
        assert!(deduced.is_err(), "{key}: {deduced:?}");
        let induced = serde_json::from_value::<InduceDescriptor>(induced);
        assert!(induced.is_err(), "{key}: {induced:?}");
    }
    for rule in rules(&key(json!({ "text": {} }))) {
        stored(&rule);
    }
}

/// A key a read leaves untyped, and another premise of the rule types as an
/// entity, is refused as the rule compiles.
#[dialog_common::test]
fn it_refuses_a_key_another_premise_types_as_an_entity() {
    let rule = deduce(
        vec![
            keyed("app.list", var("list"), var("k"), var("item")),
            read("app/name", var("k"), var("n")),
        ],
        vec![write("app/first", var("list"), var("n"))],
    );
    let descriptor: DeduceDescriptor = serde_json::from_value(rule).expect("reads");
    let made = descriptor.compile();
    assert!(
        matches!(&made, Err(TypeError::TypeInference { .. })),
        "{made:?}"
    );
}

/// A rule concluding `app/seen` of what `app/name` names, unless `absent`.
fn denying(absent: Json) -> Json {
    let mut rule = deduce(
        vec![read("app/name", var("x"), var("n"))],
        vec![write("app/seen", var("x"), var("n"))],
    );
    rule["unless"] = json!([absent]);
    rule
}

/// A shaped premise under `unless` is refused where the rule is made while
/// it is several, a read and an equality or a read and its key: a negation
/// is of one premise.
#[dialog_common::test]
fn it_refuses_a_negated_shaped_premise_that_is_several() {
    for absent in [
        read("app/item", var("x"), map(&[("a", var("a"))], None)),
        keyed(
            "app.list",
            var("x"),
            text("a"),
            map(&[("a", var("a"))], None),
        ),
        keyed("app.list", var("x"), var("n"), json!(3)),
    ] {
        let descriptor: DeduceDescriptor =
            serde_json::from_value(denying(absent.clone())).expect("reads");
        let made = descriptor.compile();
        assert!(
            matches!(&made, Err(TypeError::NegatedPattern { .. })),
            "{absent}: {made:?}"
        );
    }
}

/// A read of an entry under `unless` is one premise where its key is a text
/// or blank and its value a term. The rule is stored as it was written, and
/// what is read back is that rule.
#[dialog_common::test]
fn it_keeps_a_negated_read_of_an_entry() {
    let blank = || json!({ "?": {} });
    let mut identities = BTreeSet::new();
    for absent in [
        keyed("app.list", var("x"), blank(), json!(3)),
        keyed("app.list", var("x"), blank(), blank()),
        keyed("app.list", var("x"), blank(), var("n")),
        keyed("app.list", var("x"), text("a"), json!(3)),
        keyed("app.list", var("x"), text("a"), blank()),
    ] {
        let rule = denying(absent);
        let (bytes, identity) = stored(&rule);
        let read: DeductiveRule = body::decode(&bytes).expect("reads back");
        assert_eq!(read.this(), identity, "{rule}");
        assert!(identities.insert(identity), "{rule}: a rule of its own");
    }
}

/// A write holding a pattern with a blank cannot be built, and an
/// assertion of a blank asserts nothing: both are refused. A retraction
/// of a blank is not.
#[dialog_common::test]
fn it_refuses_a_write_it_cannot_build() {
    for writes in [
        vec![write(
            "app/view",
            var("x"),
            map(&[("name", var("n"))], Some(json!({ "?": {} }))),
        )],
        vec![write("app/view", var("x"), json!({ "?": {} }))],
    ] {
        let rule = deduce(vec![read("app/name", var("x"), var("n"))], writes);
        let descriptor: DeduceDescriptor = serde_json::from_value(rule).expect("reads");
        assert!(matches!(
            descriptor.compile(),
            Err(TypeError::WriteTerm { .. })
        ));
    }
}

/// A body holding a pattern in a cell is format 6, as every body this
/// release writes. A reader of a term in each cell refuses the pattern,
/// never reading it as a term: a term spelled `{"match": ..}` is no term.
#[dialog_common::test]
fn a_cell_reader_of_terms_refuses_a_pattern() {
    let (bytes, _) = stored(&record_read());
    assert_eq!(body::format_of(&bytes), Some(body::FORMAT));
    let pattern = map(&[("title", var("t"))], None);
    assert!(serde_json::from_value::<Term<Any>>(pattern).is_err());
}

/// A body in a format before 6 holding a pattern in a cell or a read by
/// key is no body any release wrote: it is refused, by its format.
#[dialog_common::test]
fn it_refuses_a_shaped_premise_in_a_concept_body() {
    for (format, premise) in [
        (
            body::PATTERN_FORMAT,
            read("app/item", var("this"), map(&[("title", var("t"))], None)),
        ),
        (
            body::TERMS_FORMAT,
            keyed("app.list", var("this"), var("k"), var("t")),
        ),
    ] {
        let rule = json!({
            "deduce": { "with": { "t": { "the": "app.display/title" } } },
            "when": [premise]
        });
        let stored = body::encode_as(format, &rule).expect("a body");
        assert!(
            matches!(
                DeductiveRule::read(&stored),
                Err(body::BodyError::Undecodable(reason)) if reason.contains("by key")
            ),
            "format {format}: refused"
        );
    }
}
