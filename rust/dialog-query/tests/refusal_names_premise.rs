//! The refusal of a head that doesn't fit its body says which premise bound
//! the variable, as the premise is written.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use dialog_query::error::TypeError;
use dialog_query::rule::DeductiveRuleDescriptor;
use serde_json::{Value, json};

/// The refusal of the rule that concludes `field` as `kind` of a body whose
/// first premise binds `?name`, `?age` and `?of`, and whose second reads `?of`
/// again.
fn refused(field: &str, kind: &str) -> TypeError {
    let var = |name: &str| json!({ "?": { "name": name } });
    let rule: Value = json!({
        "deduce": { "with": { field: { "the": "out/is", "as": kind } } },
        "when": [
            {
                "assert": { "with": {
                    "name": { "the": "person/name", "as": "text:" },
                    "age": { "the": "person/age", "as": "natural:" },
                    "of": { "the": "person/of", "as": "entity:" }
                } },
                "where": {
                    "this": var("this"), "name": var("name"), "age": var("age"), "of": var("of")
                }
            },
            {
                "assert": { "the": { "symbol:": "team/size" }, "cardinality": "one" },
                "where": { "of": var("of"), "is": var("size") }
            }
        ]
    });
    let rule: DeductiveRuleDescriptor = serde_json::from_value(rule).expect("a rule");
    rule.compile().expect_err("its head doesn't fit its body")
}

/// One premise binds three variables, and the refusal of each names it in the
/// same words, though the premise is written out only then.
#[dialog_common::test]
fn it_names_the_premise_in_the_refusal_of_each_variable_it_binds() {
    for (field, kind) in [("name", "natural:"), ("age", "text:"), ("of", "text:")] {
        let TypeError::HeadField {
            field: refused,
            bound_by: Some(premise),
            ..
        } = refused(field, kind)
        else {
            panic!("{field} is refused, and what bound it is named");
        };
        assert_eq!(refused, field);
        let (concept, terms) = premise.split_once(' ').expect("a concept and its terms");
        assert!(concept.starts_with("concept:"), "{premise}");
        assert_eq!(
            terms,
            "{age: ?age<Value>,name: ?name<Value>,of: ?of<Value>,this: ?this<Value>,}"
        );
    }
}
