//! A body in the formats this release writes, 4 and 5, holds only the
//! keys this release knows: one with a key it does not know is
//! undecodable, the key named, where an earlier release would have read
//! it as the rule without the key. A body in an earlier format is read
//! as the release that wrote it read it, so a key that release ignored
//! is ignored still.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use crate::rule::body::{self, BodyError, FORMAT, TERMS_FORMAT};
use crate::rule::deductive::DeductiveRule;
use serde_json::{Value, json};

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
    for format in [TERMS_FORMAT, FORMAT] {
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

/// In an earlier format, the same keys are read as the release that
/// wrote the body read them. A key in a struct is ignored, and the rule
/// is the rule without it. A binding of a field the concept does not
/// have is kept, as it was: the premise binds one more operand, and the
/// rule is another rule, under another entity.
#[dialog_common::test]
fn an_earlier_body_with_a_key_this_release_does_not_know_reads_as_it_did() {
    let plain = DeductiveRule::read(&body::encode_as(3, &rule()).expect("a body"))
        .expect("the body without the key decodes");
    for (place, spelled) in every_unknown_key() {
        let stored = body::encode_as(3, &spelled).expect("a body");
        let read = DeductiveRule::read(&stored)
            .unwrap_or_else(|error| panic!("format 3, {place}: still decodes: {error}"));
        if place == "a concept premise's bindings" {
            assert_ne!(
                read.this(),
                plain.this(),
                "format 3, {place}: the binding is kept, as it was"
            );
        } else {
            assert_eq!(
                read.this(),
                plain.this(),
                "format 3, {place}: the rule without the key"
            );
        }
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
    let deductive: crate::rule::deductive::descriptor::DeductiveRuleDescriptor =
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
