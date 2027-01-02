//! A rule a peer stored that reads one value through two reads that may both
//! be missing, each of a number type of its own (#1136): it answers the
//! subjects whose two numbers are one, and those that hold neither, as an `=`
//! holds where both of its values are missing (#1821).

use anyhow::Result;
use dialog_corpus::{Cardinality, Changes, Update as _, Value};
use dialog_query::Statement as _;
use dialog_query::rule::DeductiveRuleDescriptor;
use dialog_repository::helpers::arrive;
use serde_json::{Value as Json, json};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

fn var(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

/// The premises of the rule, its two reads in one concept and in two.
fn bodies() -> [Json; 2] {
    let text = json!({ "the": "xyz.a/t", "as": "text:" });
    let natural = json!({ "the": "xyz.a/n", "as": "natural:", "optional": true });
    let float = json!({ "the": "xyz.a/f", "as": "float:", "optional": true });
    [
        json!([
            { "assert": { "with": { "t": text, "n": natural, "f": float } },
              "where": { "this": var("this"), "t": var("t"), "n": var("y"), "f": var("y") } }
        ]),
        json!([
            { "assert": { "with": { "t": text, "n": natural } },
              "where": { "this": var("this"), "t": var("t"), "n": var("y") } },
            { "assert": { "with": { "t": text, "f": float } },
              "where": { "this": var("this"), "t": var("t"), "f": var("y") } }
        ]),
    ]
}

/// The rule arrives as a peer's does, before the facts and after them. It is
/// read by value: 4 beside 4.3 is no match, and so is one number alone.
#[dialog_common::test]
async fn it_answers_a_peers_rule_of_two_optional_reads_by_value() -> Result<()> {
    for body in bodies() {
        for facts_first in [true, false] {
            let mut notebook = Notebook::open().await?;
            notebook
                .submit("(concept :a/t :the xyz.a/t :as text) (concept :o/t :the xyz.o/t :as text)")
                .await?;
            let rule: DeductiveRuleDescriptor = serde_json::from_value(json!({
                "deduce": { "with": { "t": { "the": "xyz.o/t", "as": "text:" } } },
                "when": body
            }))?;
            let mut stored = Changes::new();
            (&rule.compile()?).assert(&mut stored);
            let mut facts = Changes::new();
            for (of, natural, float) in [
                ("x:1", Some(4), Some(4.3)),
                ("x:2", Some(4), Some(4.0)),
                ("x:3", Some(4), None),
                ("x:4", None, None),
                ("x:5", Some(3), Some(3.0)),
                ("x:6", None, Some(4.0)),
            ] {
                let mut fact = |the: &str, is: Value| -> Result<()> {
                    facts.associate(the.parse()?, of.parse()?, is, Cardinality::One);
                    Ok(())
                };
                fact("xyz.a/t", Value::String(of.into()))?;
                if let Some(natural) = natural {
                    fact("xyz.a/n", Value::UnsignedInt(natural))?;
                }
                if let Some(float) = float {
                    fact("xyz.a/f", Value::Float(float))?;
                }
            }
            let arrivals = match facts_first {
                true => [facts, stored],
                false => [stored, facts],
            };
            for changes in arrivals {
                arrive(&notebook.branch, &notebook.operator, changes).await?;
                notebook.branch.refresh(&notebook.operator).await?;
            }

            let (mut rows, _) = notebook.submit("(select (?e :o/t ?t))").await?;
            rows.sort();
            assert_eq!(
                rows,
                [
                    "(x:2 :o/t \"x:2\")",
                    "(x:4 :o/t \"x:4\")",
                    "(x:5 :o/t \"x:5\")"
                ],
                "{body}, the facts first: {facts_first}"
            );
            let (rows, _) = notebook.submit("(select (?e :a/t ?t))").await?;
            assert_eq!(rows.len(), 6, "{rows:?}");
        }
    }
    Ok(())
}
