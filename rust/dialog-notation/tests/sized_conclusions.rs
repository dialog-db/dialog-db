//! A number a rule concludes into a field of a sized type is compared by its
//! value within the rule, and read through the field's type once, where the
//! rule concludes it (#1785): by a rule and an effect, asked for with a value
//! or without, and in a recursion, live as facts come and go.
//!
//! The notation refuses to write a float into such a field, so the rules here
//! are built as an embedder builds them, or as a peer stores them.
//!
//! A test is the one writer of its branch, so it publishes with the call that
//! fails when a commit loses a race.

#![allow(deprecated)]

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

#[path = "support/row.rs"]
mod row;

use anyhow::Result;
use dialog_notation::live::Live;
use dialog_query::rule::{DeduceDescriptor, InduceDescriptor};

use serde_json::{Value as Json, json};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

/// Every order of `items`.
fn orders(items: &[Json]) -> Vec<Vec<Json>> {
    match items {
        [] => vec![Vec::new()],
        items => (0..items.len())
            .flat_map(|at| {
                let mut rest = items.to_vec();
                let first = rest.remove(at);
                orders(&rest)
                    .into_iter()
                    .map(move |rest| [vec![first.clone()], rest].concat())
            })
            .collect(),
    }
}

fn var(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

/// A read of `relation` about `of`, its number of the type `kind`, or as it
/// is stored.
fn read(relation: &str, of: &str, name: &str, kind: Option<&str>) -> Json {
    let is = match kind {
        Some(kind) => json!({ "?": { "name": name, "type": { "type": { kind: {} } } } }),
        None => var(name),
    };
    json!({
        "assert": { "the": { "symbol:": relation }, "cardinality": "many" },
        "where": { "of": var(of), "is": is }
    })
}

/// The formula `name` of `math`, by the engine's name for it.
fn formula(name: &str, cells: Json) -> Json {
    json!({ "assert": format!("math/{name}"), "where": cells })
}

/// The writes of a head that holds `?r` of `?of` in `relation`, as `kind`.
fn write(relation: &str, kind: &str, of: &str) -> Json {
    json!([{
        "attribute": { "the": relation, "as": kind, "cardinality": "many" },
        "of": var(of),
        "is": var("r")
    }])
}

/// Stores the rule `head` makes of `body`, whose negated premises are
/// under `unless`, or refuses it as the engine does.
async fn store(notebook: &Notebook, head: (&str, Json), body: &[Json]) -> Result<()> {
    let (unless, when): (Vec<Json>, Vec<Json>) = body
        .iter()
        .cloned()
        .partition(|premise| premise.get("unless").is_some());
    let unless: Vec<Json> = unless.iter().map(|each| each["unless"].clone()).collect();
    let rule = json!({ head.0: head.1, "when": when, "unless": unless });
    let transaction = notebook.branch.transaction();
    let transaction = match head.0 {
        "deduce" => {
            let rule: DeduceDescriptor = serde_json::from_value(rule)?;
            transaction.assert(rule.compile()?)
        }
        _ => {
            let rule: InduceDescriptor = serde_json::from_value(rule)?;
            transaction.assert(rule.compile()?)
        }
    };
    transaction
        .commit()
        .publish()
        .perform(&notebook.operator)
        .await?;
    notebook.branch.refresh(&notebook.operator).await?;
    Ok(())
}

/// Submits `text`, all of which is accepted, and gives its rows in order.
async fn rows(notebook: &mut Notebook, text: &str) -> Result<Vec<String>> {
    let (mut rows, said) = notebook.submit(text).await?;
    assert!(
        said.iter().all(|said| said.refusal.is_none()),
        "{text}: {said:?}"
    );
    rows.sort();
    Ok(rows)
}

/// `x:1` holds 0.5 beside 1.5, which make the 0.5 that is concluded as 0.
/// `x:2` holds 0, which is what the type reads of 0.5 and is not it. `x:3`
/// makes 300, which the type does not hold.
#[dialog_common::test]
async fn it_reads_a_number_through_the_type_once_it_is_concluded() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    rows(
        &mut notebook,
        "(concept :a/f :the xyz.a/f :as float) (concept :a/g :the xyz.a/g :as float) \
         (concept :a/any :the xyz.a/any :as any) (concept :a/zero :the xyz.a/zero :as natural)",
    )
    .await?;
    rows(
        &mut notebook,
        "(assert (x:1 :a/f 1.5)) (assert (x:1 :a/g 0.5)) (assert (x:1 :a/any 0.5)) \
         (assert (x:2 :a/f 1.5)) (assert (x:2 :a/g 0.0)) (assert (x:2 :a/any 0)) \
         (assert (x:3 :a/f 301.0)) (assert (x:3 :a/g 300.0)) (assert (x:3 :a/any 300)) \
         (assert (x:1 :a/zero 0)) (assert (x:2 :a/zero 0))",
    )
    .await?;
    let f = || read("xyz.a/f", "p", "f", Some("float"));
    let g = |name: &str| read("xyz.a/g", "p", name, Some("float"));
    let made = || {
        formula(
            "difference",
            json!({ "of": var("f"), "subtract": 1, "is": var("r") }),
        )
    };
    let mut at = 0;
    let mut wrong = Vec::new();
    for (premises, concluded) in [
        (vec![f(), made()], vec!["x:1", "x:2"]),
        (vec![f(), made(), g("r")], vec!["x:1"]),
        (
            vec![f(), made(), read("xyz.a/any", "p", "r", None)],
            vec!["x:1"],
        ),
        (
            vec![
                f(),
                made(),
                json!({ "assert": "==", "where": { "this": var("q"), "is": var("r") } }),
                g("q"),
            ],
            vec!["x:1"],
        ),
        (vec![f(), g("r"), json!({ "unless": made() })], vec!["x:2"]),
    ] {
        for body in orders(&premises) {
            at += 1;
            for form in ["deduce", "induce"] {
                let (field, relation) =
                    (format!(":made/{form}{at}"), format!("xyz.made/{form}{at}"));
                let claim = format!("(concept {field} :the {relation} :as integer8)");
                rows(&mut notebook, &claim).await?;
                let writes = write(&relation, "integer:8", "p");
                let head = match form {
                    "deduce" => writes,
                    _ => json!({ "assert": writes }),
                };
                let mut body = body.clone();
                if form == "induce" {
                    // It writes for an entity until it has written for it.
                    let mut written = read(&relation, "p", "_", None);
                    written["where"]["is"] = json!({ "?": {} });
                    body.push(json!({ "unless": written }));
                }
                store(&notebook, (form, head), &body).await?;
                // An effect runs of what is said once it is there.
                for thing in ["x:1", "x:2", "x:3"] {
                    let again = format!(
                        "(retract ({thing} :a/f {0})) (assert ({thing} :a/f {0}))",
                        if thing == "x:3" { "301.0" } else { "1.5" }
                    );
                    for one in again.split_inclusive("))") {
                        rows(&mut notebook, one).await?;
                    }
                }
                let expected: Vec<String> = concluded
                    .iter()
                    .map(|thing| format!("({thing} {field}* 0)"))
                    .collect();
                for read in [format!("(?p {field}* ?v)"), format!("(?p {field}* 0)")] {
                    let found = rows(&mut notebook, &read).await?;
                    if found != expected {
                        wrong.push(format!("{form} {body:?} {read}: {found:?}"));
                    }
                }
                // The value is bound before the rule is asked.
                let read = format!(
                    "(query (deduce (my:row :my/row* [?p ?v])) (?p :a/zero ?v) (?p {field}* ?v))"
                );
                let found = rows(&mut notebook, &read).await?;
                if found.len() != concluded.len() {
                    wrong.push(format!("{form} {body:?} {read}: {found:?}"));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// Each link of a chain makes half as much again of the number before it,
/// read through the type at each: `3`, `4` of 4.5, `6`, `9`, `13` of 13.5. The
/// chain ends where the type does. A live query of it gives, after every
/// link that comes and goes, what one asked anew does.
#[dialog_common::test]
async fn it_reads_each_number_of_a_recursion_through_its_type() -> Result<()> {
    let premises = [
        read("xyz.t/after", "a", "b", Some("entity")),
        read("xyz.t/grown", "b", "m", Some("float")),
        formula(
            "product",
            json!({ "of": var("m"), "times": var("by"), "is": var("r") }),
        ),
        read("xyz.t/by", "b", "by", Some("float")),
    ];
    for body in orders(&premises) {
        let mut notebook = Notebook::open().await?;
        rows(
            &mut notebook,
            "(concept :t/after :the xyz.t/after :as entity) (concept :t/start :the xyz.t/start :as natural8) \
             (concept :t/by :the xyz.t/by :as float) \
             (concept :t/grown :the xyz.t/grown :as natural8) \
             (rule (deduce (?a :t/grown* ?m)) (?a :t/start ?m))",
        )
        .await?;
        store(
            &notebook,
            ("deduce", write("xyz.t/grown", "natural:8", "a")),
            &body,
        )
        .await?;
        for at in 0..14 {
            rows(&mut notebook, &format!("(assert (n:{at} :t/by 1.5))")).await?;
        }
        rows(&mut notebook, "(assert (n:0 :t/start 3))").await?;
        let select = "(?a :t/grown* ?v)";
        let query = notebook.select(select)?;
        let mut standing = Live::new(notebook.branch.clone()).standing(&query)?;
        standing.poll(&notebook.operator).await?;
        let grown = [3, 4, 6, 9, 13, 19, 28, 42, 63, 94, 141, 211];
        let mut held = Vec::new();
        // Each link that comes or goes, and how far the chain reaches then.
        let up = (1..14).map(|at| ("assert", at, at + 1));
        let back = [("retract", 7, 7), ("assert", 7, 14), ("retract", 2, 2)];
        for (verb, at, reached) in up.chain(back) {
            let link = format!("({verb} (n:{at} :t/after n:{}))", at - 1);
            rows(&mut notebook, &link).await?;
            let mut expected: Vec<String> = grown
                .iter()
                .take(reached)
                .enumerate()
                .map(|(at, value)| format!("(n:{at} :t/grown* {value})"))
                .collect();
            expected.sort();
            if let Some(answers) = standing.poll(&notebook.operator).await? {
                held = answers.iter().map(row::value).collect();
                held.sort();
            }
            assert_eq!(
                rows(&mut notebook, select).await?,
                expected,
                "{body:?} {link}"
            );
            assert_eq!(held, expected, "live: {body:?} {link}");
        }
    }
    Ok(())
}
