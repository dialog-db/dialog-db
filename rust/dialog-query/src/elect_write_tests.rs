//! A deduction whose write says how the relation elects: a member of the
//! write, stored in format 6 beside the value, and part of the rule's
//! identity. A rule that names no elector keeps the body and the identity
//! it had.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use serde_json::{Value as Json, json};

use crate::error::TypeError;
use crate::rule::body::{WRITES_FORMAT, format_of};
use crate::rule::{DeduceDescriptor, DeductiveRule, InduceDescriptor};

const LATEST: &str = "app/latest";

fn variable(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

/// `(?person e/at* ?at)`.
fn body(person: &str, at: &str) -> Vec<Json> {
    vec![json!({
        "assert": { "the": { "symbol:": "e/at" }, "cardinality": "many" },
        "where": { "of": variable(person), "is": variable(at) }
    })]
}

/// `(?person app/latest {:at ?at})`, electing as `elect` says.
fn write(person: &str, at: &str, elect: Option<Json>) -> Json {
    let mut write = json!({
        "attribute": { "the": LATEST, "cardinality": "one" },
        "of": variable(person),
        "is": { "match": { "map": [[{ "text:": "at" }, variable(at)]] } }
    });
    if let Some(elect) = elect {
        write["elect"] = elect;
    }
    write
}

fn max() -> Json {
    json!({ "apply": "max", "member": "at" })
}

fn deduce(write: Json) -> Result<DeductiveRule, TypeError> {
    let descriptor: DeduceDescriptor =
        serde_json::from_value(json!({ "deduce": [write], "when": body("p", "t") }))
            .expect("a descriptor");
    descriptor.compile()
}

/// The elector is stored as written, in format 6, and read back.
#[dialog_common::test]
fn it_stores_an_elector_beside_the_value() {
    for elect in [max(), json!({ "apply": "min" })] {
        let rule = deduce(write("p", "t", Some(elect.clone()))).expect("a rule");
        let body = rule.encode();
        assert_eq!(format_of(&body), Some(WRITES_FORMAT));
        let read = DeductiveRule::decode(&body).expect("the body reads back");
        assert_eq!(read.this(), rule.this());
        assert_eq!(read.encode(), body);
        let definition =
            serde_json::to_value(rule.definition().expect("writes")).expect("a definition");
        assert_eq!(definition["deduce"][0]["elect"], elect, "{definition}");
    }
}

/// How a relation elects is part of what a rule says: `max`, `min`, no
/// elector, another member and none are five rules, and the names of the
/// variables are no part of it.
#[dialog_common::test]
fn it_identifies_a_rule_by_its_elector() {
    let electors = [
        None,
        Some(max()),
        Some(json!({ "apply": "min", "member": "at" })),
        Some(json!({ "apply": "min" })),
        Some(json!({ "apply": "max" })),
    ];
    let mut identities: Vec<_> = electors
        .into_iter()
        .map(|elect| deduce(write("p", "t", elect)).expect("a rule").this())
        .collect();
    identities.sort();
    identities.dedup();
    assert_eq!(identities.len(), 5);

    let renamed: DeduceDescriptor = serde_json::from_value(json!({
        "deduce": [write("who", "when", Some(max()))],
        "when": body("who", "when")
    }))
    .expect("a descriptor");
    assert_eq!(
        renamed.compile().expect("a rule").this(),
        deduce(write("p", "t", Some(max()))).expect("a rule").this()
    );
}

/// What cannot elect is refused as such: a relation of every value, an
/// aggregate that is not `max` or `min`, and a write that also folds.
#[dialog_common::test]
fn it_refuses_an_elector_that_elects_nothing() {
    let mut every = write("p", "t", Some(max()));
    every["attribute"]["cardinality"] = json!("many");
    let mut folded = write("p", "t", Some(json!({ "apply": "max" })));
    folded["is"] = variable("t");
    folded["fold"] = json!({ "apply": "count" });
    for refused in [
        every,
        write("p", "t", Some(json!({ "apply": "last" }))),
        write("p", "t", Some(json!({ "apply": "top" }))),
        folded,
    ] {
        let error = deduce(refused.clone()).expect_err("no elector");
        assert!(
            matches!(&error, TypeError::WriteElect { the, .. } if the == LATEST),
            "{refused}: {error}"
        );
    }
}

/// An elector ranking by a member the value written never holds is
/// refused: each candidate would be without a rank and the newest elected.
/// A value that may hold it is accepted.
#[dialog_common::test]
fn it_refuses_an_elector_by_a_member_never_written() {
    let member = |member: &str| Some(json!({ "apply": "max", "member": member }));
    let mut number = write("p", "t", member("at"));
    number["attribute"]["as"] = json!("integer:");
    number["is"] = variable("t");
    let mut constant = write("p", "t", member("at"));
    constant["is"] = json!(7);
    let mut list = write("p", "t", member("at"));
    list["is"] = json!({ "match": { "list": [variable("t")] } });
    for refused in [write("p", "t", member("title")), number, constant, list] {
        let error = deduce(refused.clone()).expect_err("no rank");
        assert!(
            matches!(&error, TypeError::WriteElect { the, reason } if the == LATEST && reason.contains("ranks by")),
            "{refused}: {error}"
        );
    }
    let mut bound = write("p", "t", member("at"));
    bound["is"] = variable("t");
    deduce(bound).expect("a variable may hold a record");
}

/// An induction stores what it writes, so its write names no elector.
#[dialog_common::test]
fn it_refuses_an_elector_in_an_induction() {
    let descriptor: InduceDescriptor = serde_json::from_value(json!({
        "induce": { "assert": [write("p", "t", Some(max()))] },
        "when": body("p", "t")
    }))
    .expect("a descriptor");
    let error = descriptor.compile().expect_err("no elector");
    assert!(matches!(&error, TypeError::WriteElect { .. }), "{error}");
    let descriptor: InduceDescriptor = serde_json::from_value(json!({
        "induce": { "retract": [write("p", "t", Some(max()))] },
        "when": body("p", "t")
    }))
    .expect("a descriptor");
    let error = descriptor.compile().expect_err("no elector");
    assert!(matches!(&error, TypeError::WriteElect { .. }), "{error}");
}
