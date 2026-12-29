#![cfg(not(target_arch = "wasm32"))]
use dialog_query::rule::DeductiveRuleDescriptor;
use serde_json::{from_value, json};

#[test]
fn it_takes_a_tied_key() {
    let var = |name: &str| json!({ "?": { "name": name } });
    let text = json!({ "the": "out/f", "as": "text:" });
    for (name, with, tie) in [
        ("entry alone", json!({ "e": { "the": { "domain": "out.k", "keyed": "dictionary" }, "as": "natural:", "cardinality": "many" } }), json!({ "this": var("e"), "is": var("e/key") })),
        ("tied", json!({ "t": text, "e": { "the": { "domain": "out.k", "keyed": "dictionary" }, "as": "natural:", "cardinality": "many" } }), json!({ "this": var("e"), "is": var("e/key") })),
        ("constant", json!({ "t": text, "e": { "the": { "domain": "out.k", "keyed": "dictionary" }, "cardinality": "many" } }), json!({ "this": var("e/key"), "is": true })),
    ] {
        let mut reads = json!({ "x": { "the": "doc/s", "cardinality": "many" } });
        let mut read = json!({ "this": var("this"), "x": var("e/key") });
        if name == "constant" {
            reads["y"] = json!({ "the": "doc/y", "cardinality": "many" });
            read["y"] = var("e");
        }
        let mut when = vec![json!({ "assert": { "with": reads }, "where": read }), json!({ "assert": "==", "where": tie })];
        if name != "entry alone" {
            when.push(json!({ "assert": "==", "where": { "this": var("t"), "is": var("e/key") } }));
        }
        match from_value::<DeductiveRuleDescriptor>(json!({ "deduce": { "with": with }, "when": when })) {
            Err(error) => println!("OLD {name}: not parsed {error}"),
            Ok(rule) => match rule.compile() {
                Err(error) => println!("OLD {name}: refused {error}"),
                Ok(rule) => println!("OLD {name}: taken, heads {:?}", rule.heads().map(|heads| heads.len()).map_err(|error| error.to_string())),
            },
        }
    }
}
