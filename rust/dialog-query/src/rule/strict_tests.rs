//! A body in the formats this release writes, 4 and 5, holds only the
//! keys this release knows: one with a key it does not know is
//! undecodable, the key named, where an earlier release would have read
//! it as the rule without the key. A body in an earlier format is read
//! as the release that wrote it read it, so a key that release ignored
//! is ignored still.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use crate::rule::DeduceDescriptor;
use crate::rule::body::{self, BodyError, FORMAT, PATTERN_FORMAT, TERMS_FORMAT};
use crate::rule::deductive::DeductiveRule;
use crate::rule::deductive::descriptor::DeductiveRuleDescriptor;
use ipld_core::ipld::Ipld;
use serde_json::{Value, json};
use std::collections::BTreeMap;

/// A rule whose body has every place a key can be: its head, a head
/// field, a premise, a concept premise's descriptor and field, a
/// binding, and a term.
fn rule() -> Value {
    json!({
        "deduce": { "with": { "friend": { "the": "social/friend", "as": "entity:" } } },
        "when": [{
            "assert": { "with": { "knows": { "the": "social/knows", "as": "entity:" } } },
            "where": {
                "this": { "?": { "name": "this" } },
                "knows": { "?": { "name": "friend" } }
            }
        }]
    })
}

/// The rule with `extra` at each place a body can hold a key, named.
fn every_unknown_key() -> Vec<(&'static str, Value)> {
    let at = |place: &'static str, put: fn(&mut Value)| {
        let mut body = rule();
        put(&mut body);
        (place, body)
    };
    vec![
        at("the body", |body| body["extra"] = json!(1)),
        at("the head", |body| body["deduce"]["extra"] = json!(1)),
        at("a head field", |body| {
            body["deduce"]["with"]["friend"]["extra"] = json!(1)
        }),
        at("a premise", |body| body["when"][0]["extra"] = json!(1)),
        at("a concept premise's concept", |body| {
            body["when"][0]["assert"]["extra"] = json!(1)
        }),
        at("a concept premise's field", |body| {
            body["when"][0]["assert"]["with"]["knows"]["extra"] = json!(1)
        }),
        at("a concept premise's bindings", |body| {
            body["when"][0]["where"]["extra"] = json!({ "?": { "name": "x" } })
        }),
        at("a term", |body| {
            body["when"][0]["where"]["this"]["?"]["extra"] = json!(1)
        }),
    ]
}

/// In the formats this release writes, a key it does not know is
/// refused as undecodable, and the refusal names the key.
#[dialog_common::test]
fn a_current_body_with_a_key_this_release_does_not_know_is_undecodable() {
    for format in [TERMS_FORMAT, PATTERN_FORMAT] {
        let plain = body::encode_as(format, &rule()).expect("a body");
        assert!(
            DeductiveRule::read(&plain).is_ok(),
            "format {format}: the body without the key decodes"
        );
        for (place, spelled) in every_unknown_key() {
            let stored = body::encode_as(format, &spelled).expect("a body");
            let read = DeductiveRule::read(&stored);
            assert!(
                matches!(
                    &read,
                    Err(BodyError::Undecodable(reason)) if reason.contains("unknown field `extra`")
                ),
                "format {format}, {place}: refused, the key named: {read:?}"
            );
        }
    }
}

/// A body of a set of writes is read as strictly: a key this release
/// does not know beside the head, in a write, in a write's attribute or
/// in one of its terms refuses the body, named; so does one in a write
/// spelled as a concept's field. A key of the map of fields is a name,
/// and one that names no field refuses the body too.
#[dialog_common::test]
fn a_body_of_writes_with_a_key_this_release_does_not_know_is_undecodable() {
    type Place = (&'static str, fn(&mut Value));
    let refuses = |current: &Value, places: Vec<Place>, named: bool| {
        assert!(DeductiveRule::read(&body::encode_as(FORMAT, current).expect("a body")).is_ok());
        for (place, put) in places {
            let mut spelled = current.clone();
            put(&mut spelled);
            let read = DeductiveRule::read(&body::encode_as(FORMAT, &spelled).expect("a body"));
            assert!(
                matches!(
                    &read,
                    Err(BodyError::Undecodable(reason))
                        if !named || reason.contains("unknown field `extra`")
                ),
                "{place}: refused, the key named: {read:?}"
            );
        }
    };

    // A concept's head: its writes spelled as the concept's fields.
    let compiled = DeductiveRule::read(&body::encode_as(TERMS_FORMAT, &rule()).expect("a body"))
        .expect("the rule reads");
    let stored = compiled.encode();
    assert_eq!(body::format_of(&stored), Some(FORMAT));
    let fields: Value = serde_json::to_value(compiled.canonical_descriptor()).expect("json");
    assert!(fields["deduce"].is_object(), "spelled as fields: {fields}");
    let field = fields["deduce"]
        .as_object()
        .and_then(|map| map.keys().next())
        .expect("a field")
        .clone();
    let mut in_field = fields.clone();
    in_field["deduce"][&field]["extra"] = json!(1);
    refuses(
        &fields,
        vec![("the body", |body| body["extra"] = json!(1))],
        true,
    );
    let read = DeductiveRule::read(&body::encode_as(FORMAT, &in_field).expect("a body"));
    assert!(
        matches!(
            &read,
            Err(BodyError::Undecodable(reason)) if reason.contains("unknown field `extra`")
        ),
        "a write spelled as a field: refused, the key named: {read:?}"
    );
    refuses(
        &fields,
        vec![("a name of no field", |body| {
            body["deduce"]["extra"] = json!(1)
        })],
        false,
    );

    // A head of two entities: a list of writes.
    let descriptor: DeduceDescriptor = serde_json::from_value(json!({
        "deduce": [
            {
                "attribute": { "the": "social/friend", "as": "entity:" },
                "of": { "?": { "name": "this" } },
                "is": { "?": { "name": "friend" } }
            },
            {
                "attribute": { "the": "social/known-by", "as": "entity:", "cardinality": "many" },
                "of": { "?": { "name": "friend" } },
                "is": { "?": { "name": "this" } }
            }
        ],
        "when": rule()["when"]
    }))
    .expect("a descriptor");
    let compiled = descriptor.compile().expect("the rule compiles");
    let writes: Value = serde_json::to_value(compiled.canonical_descriptor()).expect("json");
    assert!(writes["deduce"].is_array(), "spelled as writes: {writes}");
    refuses(
        &writes,
        vec![
            ("the body", |body| body["extra"] = json!(1)),
            ("a write", |body| body["deduce"][0]["extra"] = json!(1)),
            ("a write's attribute", |body| {
                body["deduce"][0]["attribute"]["extra"] = json!(1)
            }),
            ("a write's entity", |body| {
                body["deduce"][0]["of"]["?"]["extra"] = json!(1)
            }),
        ],
        true,
    );
}

/// A write of the rule [`rule`] concludes, in the list spelling.
fn friend_write() -> Value {
    json!({
        "attribute": { "the": "social/friend", "as": "entity:" },
        "of": { "?": { "name": "this" } },
        "is": { "?": { "name": "friend" } }
    })
}

/// A deduction retracts nothing, and a spelling that has it retract is
/// refused with [`TypeError::RetractInDeduction`] wherever it is read:
/// from JSON as a [`DeduceDescriptor`], and from a stored body as
/// undecodable. Both spellings are tried, `retract` beside `deduce` and
/// a `deduce` map holding `assert` and `retract`. A `deduce` map holding
/// only `assert` is refused, the key named, rather than read as a field
/// of that name.
#[dialog_common::test]
fn a_deduction_that_retracts_is_refused_wherever_it_is_read() {
    use crate::error::TypeError;
    let refusal = TypeError::RetractInDeduction.to_string();
    let when = rule()["when"].clone();
    let plain = json!({ "deduce": [friend_write()], "when": when });
    assert!(serde_json::from_value::<DeduceDescriptor>(plain.clone()).is_ok());
    assert!(DeductiveRule::read(&body::encode_as(FORMAT, &plain).expect("a body")).is_ok());

    let beside = json!({ "deduce": [friend_write()], "retract": [friend_write()], "when": when });
    let nested = json!({
        "deduce": { "assert": [friend_write()], "retract": [friend_write()] },
        "when": when
    });
    for (place, spelled) in [("beside `deduce`", beside), ("in a map of writes", nested)] {
        let json = serde_json::from_value::<DeduceDescriptor>(spelled.clone());
        assert!(
            matches!(&json, Err(error) if error.to_string().contains(&refusal)),
            "JSON, {place}: refused as retracting: {:?}",
            json.map(|_| ())
        );
        let stored = DeductiveRule::read(&body::encode_as(FORMAT, &spelled).expect("a body"));
        assert!(
            matches!(&stored, Err(BodyError::Undecodable(reason)) if reason.contains(&refusal)),
            "stored, {place}: refused as retracting: {:?}",
            stored.map(|_| ())
        );
    }

    let asserting = json!({ "deduce": { "assert": [friend_write()] }, "when": when });
    let json = serde_json::from_value::<DeduceDescriptor>(asserting.clone());
    assert!(
        matches!(&json, Err(error) if error.to_string().contains("`assert`")),
        "JSON: an `assert` of writes under `deduce` refused, named: {:?}",
        json.map(|_| ())
    );
    let stored = DeductiveRule::read(&body::encode_as(FORMAT, &asserting).expect("a body"));
    assert!(
        matches!(&stored, Err(BodyError::Undecodable(reason)) if reason.contains("`assert`")),
        "stored: an `assert` of writes under `deduce` refused, named: {:?}",
        stored.map(|_| ())
    );
}

/// A descriptor of writes read from JSON is as strict as a stored body:
/// a key it does not know beside the head, in an inductive head, or in
/// a write is refused, named, rather than dropped.
#[dialog_common::test]
fn a_descriptor_of_writes_read_from_json_refuses_a_key_it_does_not_know() {
    use crate::rule::{InduceDescriptor, Write};
    let when = rule()["when"].clone();
    let deduction = json!({ "deduce": [friend_write()], "when": when });
    let induction = json!({ "induce": { "assert": [friend_write()] }, "when": when });
    assert!(serde_json::from_value::<DeduceDescriptor>(deduction.clone()).is_ok());
    assert!(serde_json::from_value::<InduceDescriptor>(induction.clone()).is_ok());
    assert!(serde_json::from_value::<Write>(friend_write()).is_ok());

    let unknown = |result: Result<(), serde_json::Error>, place: &str| {
        assert!(
            matches!(&result, Err(error) if error.to_string().contains("unknown field `extra`")),
            "{place}: refused, the key named: {result:?}"
        );
    };
    let mut beside = deduction.clone();
    beside["extra"] = json!(1);
    unknown(
        serde_json::from_value::<DeduceDescriptor>(beside).map(|_| ()),
        "beside a deduction",
    );
    let mut in_write = deduction;
    in_write["deduce"][0]["extra"] = json!(1);
    unknown(
        serde_json::from_value::<DeduceDescriptor>(in_write).map(|_| ()),
        "in a deduction's write",
    );
    let mut beside = induction.clone();
    beside["extra"] = json!(1);
    unknown(
        serde_json::from_value::<InduceDescriptor>(beside).map(|_| ()),
        "beside an induction",
    );
    let mut in_head = induction.clone();
    in_head["induce"]["extra"] = json!(1);
    unknown(
        serde_json::from_value::<InduceDescriptor>(in_head).map(|_| ()),
        "in an induction's head",
    );
    let mut in_write = induction;
    in_write["induce"]["assert"][0]["extra"] = json!(1);
    unknown(
        serde_json::from_value::<InduceDescriptor>(in_write).map(|_| ()),
        "in an induction's write",
    );
    let mut write = friend_write();
    write["extra"] = json!(1);
    unknown(
        serde_json::from_value::<Write>(write).map(|_| ()),
        "a write",
    );
}

/// A key in the parameter record of a concept a type's `as` lists,
/// which no concept has, refuses the body by name, as an unknown key in
/// a type's member does.
#[dialog_common::test]
fn a_current_body_refuses_a_key_beside_a_concept_a_type_conforms_to() {
    let rule = deduce(json!({
        "deduce": { "with": { "value": { "the": "demo.t/kept" } } },
        "when": [
            {
                "assert": { "with": { "value": { "the": "demo.t/value" } } },
                "where": {
                    "this": { "?": { "name": "this" } },
                    "value": { "?": { "name": "value" } }
                }
            },
            {
                "assert": "type",
                "where": {
                    "of": { "?": { "name": "value" } },
                    "is": { "type": { "entity": {} }, "as": [{ "concept:a": {} }] }
                }
            }
        ]
    }));
    let stored = rule.encode();
    assert!(
        DeductiveRule::read_unstored(&stored).is_some(),
        "the body as written"
    );
    let mut body: Value = serde_ipld_dagcbor::from_slice(&stored).expect("a body");
    let entry = body["rule"]["when"]
        .as_array_mut()
        .and_then(|premises| {
            premises
                .iter_mut()
                .find(|premise| premise["assert"] == "type")
        })
        .map(|premise| &mut premise["where"]["is"]["as"][0]["concept:a"])
        .expect("the conformance entry");
    *entry = json!({ "junk": 1 });
    let bytes = serde_ipld_dagcbor::to_vec(&body).expect("a body");
    let read = DeductiveRule::read(&bytes);
    assert!(
        matches!(&read, Err(BodyError::Undecodable(reason)) if reason.contains("as.concept:a.junk")),
        "refused, the key named: {read:?}"
    );
}

/// In an earlier format, the same keys are read as the release that
/// wrote the body read them, and the rule is the rule without the key. A
/// key in a struct is ignored. A binding of a name the concept does not
/// have reads nothing, and is read as absent (#932): an earlier release
/// kept one when it dropped an optional field its premise left blank.
#[dialog_common::test]
fn an_earlier_body_with_a_key_this_release_does_not_know_reads_as_it_did() {
    let plain = DeductiveRule::read(&body::encode_as(3, &rule()).expect("a body"))
        .expect("the body without the key decodes");
    for (place, spelled) in every_unknown_key() {
        let stored = body::encode_as(3, &spelled).expect("a body");
        let read = DeductiveRule::read(&stored)
            .unwrap_or_else(|error| panic!("format 3, {place}: still decodes: {error}"));
        assert_eq!(
            read.this(),
            plain.this(),
            "format 3, {place}: the rule without the key"
        );
    }
}

/// A formula premise is held to the same: a key beside it, and a
/// binding of a parameter the formula does not take, are refused in a
/// current body and the key named.
#[dialog_common::test]
fn a_current_body_refuses_a_formula_premise_key_it_does_not_know() {
    let rule = || {
        json!({
            "deduce": { "with": { "total": { "the": "probe/total", "as": "natural:" } } },
            "when": [
                {
                    "assert": { "with": { "count": { "the": "probe/count", "as": "natural:" } } },
                    "where": { "this": { "?": { "name": "this" } }, "count": { "?": { "name": "n" } } }
                },
                {
                    "assert": "math/sum",
                    "where": { "of": { "?": { "name": "n" } }, "with": 1, "is": { "?": { "name": "total" } } }
                }
            ]
        })
    };
    let plain = body::encode_as(TERMS_FORMAT, &rule()).expect("a body");
    assert!(
        DeductiveRule::read(&plain).is_ok(),
        "the formula rule decodes"
    );
    let mut beside = rule();
    beside["when"][1]["extra"] = json!(1);
    let mut binding = rule();
    binding["when"][1]["where"]["extra"] = json!(1);
    for (place, spelled) in [("beside the formula", beside), ("in its bindings", binding)] {
        let stored = body::encode_as(TERMS_FORMAT, &spelled).expect("a body");
        let read = DeductiveRule::read(&stored);
        assert!(
            matches!(
                &read,
                Err(BodyError::Undecodable(reason)) if reason.contains("unknown field `extra`")
            ),
            "{place}: refused, the key named: {read:?}"
        );
    }
}

/// A field whose attribute reads a variable layer (`in: ?at`) is bound
/// to that layer by the premise, under the layer variable's name, beside
/// the concept's fields. That binding is a key this release knows: a
/// current body holding one reads back as the rule it is, deductive or
/// inductive.
#[dialog_common::test]
fn a_current_body_binding_a_variable_layer_reads_back() {
    use crate::rule::inductive::InductiveRule;
    let premise = json!({
        "assert": { "with": { "target": {
            "the": "cmd.ping/target", "as": "Entity", "in": { "?": { "name": "at" } }
        } } },
        "where": { "target": { "?": { "name": "this" } }, "at": { "?": { "name": "seen" } } }
    });
    let head = json!({
        "with": { "seen": { "the": "log/seen", "as": "Entity", "in": "session:state" } }
    });
    let deductive: DeductiveRuleDescriptor =
        serde_json::from_value(json!({ "deduce": head, "when": [premise] })).expect("a rule");
    let deductive = deductive.compile().expect("the rule compiles");
    let read = DeductiveRule::read(&deductive.encode());
    assert!(
        matches!(&read, Ok(rule) if rule.stored_as(&deductive.this())),
        "deductive: reads back as the rule it is: {:?}",
        read.map(|_| ())
    );
    let inductive: InductiveRule =
        serde_json::from_value(json!({ "assert!": head, "when": [premise] })).expect("a rule");
    let read = InductiveRule::read(&inductive.encode());
    assert!(
        matches!(&read, Ok(rule) if rule.stored_as(&inductive.this())),
        "inductive: reads back as the rule it is: {:?}",
        read.map(|_| ())
    );
}

/// The key every variant of [`every_body`] inserts.
const UNKNOWN: &str = "zz_unknown";

/// A deductive rule, compiled from its descriptor.
fn deduce(rule: Value) -> DeductiveRule {
    serde_json::from_value::<DeductiveRuleDescriptor>(rule)
        .expect("a descriptor")
        .compile_unstored()
        .expect("the rule compiles")
}

/// The bodies of rules of every shape the strict tests and the fixtures
/// store, named: concept premises asserted and under `unless`, a
/// formula, a constraint, a variable layer, an optional head field,
/// every attribute read, a map pattern, and inductive heads asserting
/// and retracting. A deductive rule admits no `reduce`, so none holds one.
fn every_body() -> Vec<(String, Vec<u8>)> {
    use crate::attribute::query::AttributeQuery;
    use crate::concept::query::ConceptQuery;
    use crate::corpus::{Composite, Value as Corpus};
    use crate::premise::Premise;
    use crate::proposition::Proposition;
    use crate::proposition::attribute::tests::every_read;
    use crate::rule::inductive::InductiveRule;
    use crate::types::Any;
    use crate::{
        Cardinality, ConceptDescriptor, Entity, MapPattern, Parameters, Pattern, Term, the,
    };

    let probe: ConceptDescriptor = serde_json::from_value(json!({
        "with": { "out": { "the": "probe/out" } }
    }))
    .expect("a concept");
    let mut bodies: Vec<(String, Vec<u8>)> = vec![
        ("concept premise".into(), deduce(rule()).encode()),
        (
            "formula and constraint".into(),
            deduce(json!({
                "deduce": { "with": { "total": { "the": "probe/total", "as": "natural:" } } },
                "when": [
                    {
                        "assert": { "with": { "count": { "the": "probe/count", "as": "natural:" } } },
                        "where": { "this": { "?": { "name": "this" } }, "count": { "?": { "name": "n" } } }
                    },
                    {
                        "assert": "math/sum",
                        "where": { "of": { "?": { "name": "n" } }, "with": 1, "is": { "?": { "name": "total" } } }
                    },
                    { "assert": "==", "where": { "this": { "?": { "name": "n" } }, "is": 2 } }
                ]
            }))
            .encode(),
        ),
        (
            "unless, optional head field".into(),
            deduce(json!({
                "deduce": { "with": {
                    "name": { "the": "probe.view/name", "as": "text:" },
                    "at": { "the": "probe.view/at", "as": "text:", "optional": true }
                } },
                "when": [{
                    "assert": { "with": {
                        "name": { "the": "probe/name", "as": "text:" },
                        "at": { "the": "probe/at", "as": "text:", "optional": true }
                    } },
                    "where": {
                        "this": { "?": { "name": "this" } },
                        "name": { "?": { "name": "name" } },
                        "at": { "?": { "name": "at" } }
                    }
                }],
                "unless": [{
                    "assert": { "with": { "flag": { "the": "probe/flag", "as": "text:" } } },
                    "where": { "this": { "?": { "name": "this" } } }
                }]
            }))
            .encode(),
        ),
    ];
    let layered = |assert: &str| {
        json!({
            assert: { "with": { "seen": { "the": "log/seen", "as": "Entity", "in": "session:state" } } },
            "when": [{
                "assert": { "with": { "target": {
                    "the": "cmd.ping/target", "as": "Entity", "in": { "?": { "name": "at" } }
                } } },
                "where": { "target": { "?": { "name": "this" } }, "at": { "?": { "name": "seen" } } }
            }]
        })
    };
    for head in ["assert!", "retract!"] {
        let rule: InductiveRule = serde_json::from_value(layered(head)).expect("a rule");
        bodies.push((format!("{head} over a variable layer"), rule.encode()));
    }
    for (name, read) in every_read() {
        let premises = vec![
            AttributeQuery::new(
                Term::from(the!("probe.source/relation")),
                Term::<Entity>::var("this"),
                Term::var("the"),
                Term::blank(),
                Some(Cardinality::Many),
            )
            .into(),
            AttributeQuery::new(
                Term::from(the!("probe.source/out")),
                Term::<Entity>::var("this"),
                Term::var("out"),
                Term::blank(),
                Some(Cardinality::Many),
            )
            .into(),
            Premise::Assert(read),
        ];
        let rule = DeductiveRule::unstored(probe.clone(), premises).expect("the rule compiles");
        bodies.push((format!("attribute read {name}"), rule.encode()));
    }
    let by: Corpus = Composite::map([(Corpus::String("name".into()), Corpus::String("me".into()))])
        .expect("a map")
        .into();
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.set(
        "payload".into(),
        Pattern::Map(
            MapPattern::new([
                (
                    Corpus::String("title".into()),
                    Pattern::Term(Term::var("heading")),
                ),
                (
                    Corpus::String("by".into()),
                    Pattern::Term(Term::Constant(by)),
                ),
            ])
            .expect("a pattern")
            .with_rest(Term::<Any>::blank()),
        ),
    );
    let payload: ConceptDescriptor = serde_json::from_value(json!({
        "with": { "payload": { "the": "note/payload", "as": "composite:map", "cardinality": "many" } }
    }))
    .expect("a concept");
    let heading: ConceptDescriptor = serde_json::from_value(json!({
        "with": { "heading": { "the": "note/heading", "as": "text:", "cardinality": "many" } }
    }))
    .expect("a concept");
    let pattern = DeductiveRule::new(
        heading,
        vec![Premise::Assert(Proposition::Concept(ConceptQuery {
            predicate: payload,
            terms,
        }))],
    )
    .expect("the rule compiles");
    bodies.push(("map pattern with a map constant".into(), pattern.encode()));
    bodies.extend(fixture_bodies());
    bodies
}

/// Every rule body the repository's transaction fixtures hold, as each
/// release stored it, named `fixture rule`.
fn fixture_bodies() -> Vec<(String, Vec<u8>)> {
    let fixtures = [
        (
            "v0.4.0",
            include_str!(
                "../../../dialog-repository/src/repository/branch/transaction/fixtures/v0.4.0.json"
            ),
        ),
        (
            "main-120fba8",
            include_str!(
                "../../../dialog-repository/src/repository/branch/transaction/fixtures/main-120fba8.json"
            ),
        ),
        (
            "main-f8f2655",
            include_str!(
                "../../../dialog-repository/src/repository/branch/transaction/fixtures/main-f8f2655.json"
            ),
        ),
        (
            "main-853c04c-optional",
            include_str!(
                "../../../dialog-repository/src/repository/branch/transaction/fixtures/main-853c04c-optional.json"
            ),
        ),
        (
            "v0.5.0-optional",
            include_str!(
                "../../../dialog-repository/src/repository/branch/transaction/fixtures/v0.5.0-optional.json"
            ),
        ),
        (
            "v0.5.0-optional-blank",
            include_str!(
                "../../../dialog-repository/src/repository/branch/transaction/fixtures/v0.5.0-optional-blank.json"
            ),
        ),
    ];
    let mut bodies = Vec::new();
    for (fixture, text) in fixtures {
        let json: Value = serde_json::from_str(text).expect("the fixture parses");
        for (name, rule) in json["rules"].as_object().expect("the fixture's rules") {
            for fact in rule["facts"].as_array().expect("the rule's facts") {
                if fact["the"] != "dialog.rule/source" {
                    continue;
                }
                let hex = fact["is"]["bytes"].as_str().expect("a body");
                let body = (0..hex.len())
                    .step_by(2)
                    .map(|at| u8::from_str_radix(&hex[at..at + 2], 16).expect("hex"))
                    .collect();
                bodies.push((format!("fixture {fixture} {name}"), body));
            }
        }
    }
    bodies
}

/// One step of a path into a body: a map's key or a list's index.
#[derive(Clone, Debug)]
enum Step {
    Key(String),
    Index(usize),
}

/// Every place a map sits in `node`, as the path leading to it, `node`
/// itself first.
fn objects(node: &Ipld, at: &mut Vec<Step>, found: &mut Vec<Vec<Step>>) {
    match node {
        Ipld::Map(map) => {
            found.push(at.clone());
            for (key, value) in map {
                at.push(Step::Key(key.clone()));
                objects(value, at, found);
                at.pop();
            }
        }
        Ipld::List(list) => {
            for (index, value) in list.iter().enumerate() {
                at.push(Step::Index(index));
                objects(value, at, found);
                at.pop();
            }
        }
        _ => {}
    }
}

/// The map at `path` in `node`.
fn map_at<'a>(node: &'a mut Ipld, path: &[Step]) -> &'a mut BTreeMap<String, Ipld> {
    let node = path.iter().fold(node, |node, step| match (node, step) {
        (Ipld::Map(map), Step::Key(key)) => map.get_mut(key).expect("the key"),
        (Ipld::List(list), Step::Index(index)) => &mut list[*index],
        _ => unreachable!("a path follows the body"),
    });
    match node {
        Ipld::Map(map) => map,
        _ => unreachable!("a path leads to a map"),
    }
}

/// The rule `bytes` hold, read as the kind it is.
fn read(inductive: bool, bytes: &[u8]) -> Result<(), BodyError> {
    use crate::rule::inductive::InductiveRule;
    if inductive {
        InductiveRule::read(bytes).map(|_| ())
    } else {
        match DeductiveRule::read(bytes) {
            // It reads, as a rule that no definition says.
            Err(BodyError::IllTyped(_)) if DeductiveRule::read_unstored(bytes).is_some() => Ok(()),
            read => read.map(|_| ()),
        }
    }
}

/// Every rule body the strict tests and the repository's fixtures store,
/// with a key this release does not know put into each map at any depth
/// (the envelope, the head, a field, a premise asserted or under
/// `unless`, a formula's and a constraint's bindings, a term, a
/// variable's type, a pattern), is
/// refused as undecodable in each format this release writes that reads
/// the body without it. It fails if a read accepts a body holding one
/// anywhere, which would run as the rule without it.
///
/// A map of fixed keys refuses the key by name. Two kinds of map hold
/// keys the format gives a meaning, so a key there is no unknown key but
/// a malformed value, refused as one, the key not named:
///
/// - an open map, whose keys the rule's author names: a concept's fields
///   (`with`) and a map pattern's entries (`match`);
/// - a tag, a map of one key naming a type or a variant: a typed
///   constant, a relation (`the`), a layer (`in`), a variable's `type`.
///   A variable (`{"?": ...}`) is no tag, and names a key beside `?`.
#[dialog_common::test]
fn every_object_of_every_body_refuses_a_key_this_release_does_not_know() {
    let mut missed = Vec::new();
    let mut checked = 0usize;
    let mut unread = Vec::new();
    for (name, stored) in every_body() {
        let Ipld::Map(envelope) = serde_ipld_dagcbor::from_slice::<Ipld>(&stored).expect("a body")
        else {
            panic!("{name}: a body is a map");
        };
        let rule = match envelope.get("rule") {
            Some(rule) => rule.clone(),
            None => Ipld::Map(envelope.clone()),
        };
        let inductive = matches!(&rule, Ipld::Map(map) if map.contains_key("assert!") || map.contains_key("retract!") || map.contains_key("induce"));
        let mut places = Vec::new();
        objects(&rule, &mut Vec::new(), &mut places);
        let mut read_in = 0;
        for format in [TERMS_FORMAT, PATTERN_FORMAT, FORMAT] {
            let plain = body::encode_as(format, &rule).expect("a body");
            if read(inductive, &plain).is_err() {
                continue;
            }
            read_in += 1;
            let mut spelled_at = |place: Option<&Vec<Step>>| {
                let mut rule = rule.clone();
                let mut envelope =
                    BTreeMap::from([("format".to_string(), Ipld::Integer(format.into()))]);
                let named = match place {
                    Some(place) => {
                        let map = map_at(&mut rule, place);
                        // A map of names is open: a key there is a name, a
                        // concept's field or a pattern's entry, or a write
                        // of a concept's field in a head of format 6.
                        let fields = format == FORMAT
                            && match place.as_slice() {
                                [Step::Key(key)] => key == "deduce",
                                [Step::Key(induce), Step::Key(key)] => {
                                    induce == "induce" && (key == "assert" || key == "retract")
                                }
                                _ => false,
                            };
                        let open = fields
                            || matches!(
                                place.last(),
                                Some(Step::Key(key)) if key == "with" || key == "match"
                            );
                        let tag = map.len() == 1 && !map.contains_key("?");
                        map.insert(UNKNOWN.into(), Ipld::Integer(1));
                        !open && !tag
                    }
                    None => {
                        envelope.insert(UNKNOWN.into(), Ipld::Integer(1));
                        true
                    }
                };
                envelope.insert("rule".into(), rule);
                let bytes = serde_ipld_dagcbor::to_vec(&Ipld::Map(envelope)).expect("a body");
                let result = read(inductive, &bytes);
                checked += 1;
                let refused = match &result {
                    Err(BodyError::Undecodable(reason)) => !named || reason.contains(UNKNOWN),
                    _ => false,
                };
                if !refused {
                    missed.push(format!("{name}, format {format}, at {place:?}: {result:?}"));
                }
            };
            spelled_at(None);
            for place in &places {
                spelled_at(Some(place));
            }
        }
        if read_in == 0 {
            unread.push(name);
        }
    }
    // A fixture body that reads in no format this release writes, as it
    // stands, has no variant to try: a body spelling a read under a pick
    // (v0.4.0), which `upgrade_rules` rewrites before it reads; a head
    // typed past its body (`text-into-integer`), refused as it compiles;
    // and a body binding a field its concept lacks (the 0.5.0 blank
    // ones), which a format 4 or 5 body may not.
    assert_eq!(
        unread,
        [
            "fixture v0.4.0 reach_from_contact",
            "fixture v0.4.0 state_from_raw",
            "fixture v0.4.0 tag_from_label",
            "fixture v0.4.0 tagger",
            "fixture v0.4.0 top_from_salary",
            "fixture main-f8f2655 text-into-integer",
            "fixture v0.5.0-optional-blank optional_left_blank",
            "fixture v0.5.0-optional-blank optional_left_blank_induced",
        ],
        "the bodies read in no format this release writes"
    );
    assert!(
        missed.is_empty(),
        "{} of {checked} variants not refused naming the key:\n{}",
        missed.len(),
        missed.join("\n")
    );
}
