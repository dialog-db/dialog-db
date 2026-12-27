//! The key of an entry a head writes into a keyed collection names the
//! attribute the entry is stored under, and a name is text. A rule that
//! gives another value is refused when it is compiled, whatever the entry's
//! value is.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use crate::DeductiveRule;
use crate::error::TypeError;
use crate::rule::DeductiveRuleDescriptor;
use serde_json::{Value as Json, json};

fn var(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

fn read(the: &str, kind: &str, is: &str) -> Json {
    json!({
        "assert": { "with": { "value": { "the": the, "as": kind } } },
        "where": { "this": var("this"), "value": var(is) }
    })
}

fn entry(is: Json, key: Json) -> Json {
    json!({
        "attribute": { "the": "note.count/[symbol]", "as": "natural:" },
        "of": var("this"),
        "is": is,
        "key": key
    })
}

/// `head`, of what is read: `?k` as `key`, `?n` a natural, and `?two`, which
/// an equality ties to 2.
fn rule(head: Json, key: &str) -> Result<DeductiveRule, TypeError> {
    let descriptor: DeductiveRuleDescriptor = serde_json::from_value(json!({
        "deduce": head,
        "when": [
            read("note/kind", key, "k"),
            read("note/size", "natural:", "n"),
            { "assert": "==", "where": { "this": var("two"), "is": 2 } }
        ]
    }))
    .expect("a rule");
    descriptor.compile()
}

#[dialog_common::test]
fn it_refuses_a_key_that_is_no_text() {
    for key in ["entity:", "natural:", "boolean:"] {
        for is in [json!(2), var("n"), var("two")] {
            let sound = json!({
                "attribute": { "the": "note/size-of", "as": "natural:" },
                "of": var("this"),
                "is": var("n")
            });
            let bad = entry(is.clone(), var("k"));
            for head in [
                json!([bad.clone()]),
                json!([bad.clone(), sound.clone()]),
                json!([sound, bad]),
            ] {
                let refused = rule(head.clone(), key);
                assert!(
                    matches!(&refused, Err(TypeError::HeadField { variable, reason, .. })
                        if variable == "k" && reason.contains("a name is text")),
                    "{head} by {key}: {refused:?}"
                );
            }
        }
    }
    // Written out, too.
    let refused = rule(json!([entry(json!(2), json!(7))]), "text:");
    assert!(
        matches!(&refused, Err(TypeError::HeadField { reason, .. })
            if reason.contains("a name is text")),
        "{refused:?}"
    );
}

/// What is accepted concludes: each relation its head writes has a rule.
#[dialog_common::test]
fn it_accepts_a_key_that_is_text_or_may_be() -> anyhow::Result<()> {
    for is in [json!(2), var("n"), var("two")] {
        for key in [var("k"), json!("a")] {
            let head = json!([entry(is.clone(), key)]);
            assert_eq!(rule(head, "text:")?.heads()?.len(), 1);
        }
        // Of no declared type, it is text or it is not: an entry is
        // concluded where it is.
        let untyped: DeductiveRuleDescriptor = serde_json::from_value(json!({
            "deduce": [entry(is, var("k"))],
            "when": [
                {
                    "assert": { "with": { "value": { "the": "note/kind" } } },
                    "where": { "this": var("this"), "value": var("k") }
                },
                read("note/size", "natural:", "n"),
                { "assert": "==", "where": { "this": var("two"), "is": 2 } }
            ]
        }))?;
        assert_eq!(untyped.compile()?.heads()?.len(), 1);
    }
    Ok(())
}
