//! What a formula takes: two values in a list, `[?a ?b]`, where their order
//! says which is which, and two values by name elsewhere. A stored rule holds
//! them as they are written, and a rule 0.5 stored comes over to the same.

use std::collections::BTreeSet;

use anyhow::{Result, bail};
use base58::ToBase58 as _;
use dialog_corpus::{Cardinality, Changes, Entity, Relation, Statement as _, Update as _, Value};
use dialog_notation::compiler::check;
use dialog_notation::syntax_rules::stored;
use dialog_notation::{Analyzer, Error, Step, Syntax, read};
use dialog_query::definition::text::value;
use serde_json::{Value as Json, json};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

const CONCEPTS: &str = "
    (concept :n/a :the xyz.n/a :as any)
    (concept :n/b :the xyz.n/b :as any)
    (concept :n/r :the xyz.n/r :as any)
    (concept :n/kept :the xyz.n/kept :as any)
    (concept :rule/quarantined :the dialog.rule/quarantined :as entity)";

/// Each formula whose two values are not alike: the engine's name, its cells
/// with what each is given, how it is written, and what it gives.
fn uneven() -> [(
    &'static str,
    [(&'static str, Json); 2],
    &'static str,
    &'static str,
); 11] {
    let float = |number: f64| json!({ "float:": number });
    let text = |text: &str| json!(text);
    [
        (
            "math/sum",
            [("of", float(17.0)), ("with", float(5.0))],
            "([17.0 5.0] math-sum ?r)",
            "22.0",
        ),
        (
            "math/difference",
            [("of", float(17.0)), ("subtract", float(5.0))],
            "([17.0 5.0] math-difference ?r)",
            "12.0",
        ),
        (
            "math/product",
            [("of", float(17.0)), ("times", float(5.0))],
            "([17.0 5.0] math-product ?r)",
            "85.0",
        ),
        (
            "math/quotient",
            [("of", float(17.0)), ("by", float(5.0))],
            "([17.0 5.0] math-quotient ?r)",
            "3.4",
        ),
        (
            "math/modulo",
            [("of", float(17.0)), ("by", float(5.0))],
            "([17.0 5.0] math-modulo ?r)",
            "2.0",
        ),
        (
            "boolean/and",
            [("left", json!(true)), ("right", json!(false))],
            "([true false] boolean-and ?r)",
            "false",
        ),
        (
            "boolean/or",
            [("left", json!(true)), ("right", json!(false))],
            "([true false] boolean-or ?r)",
            "true",
        ),
        (
            "text/concatenate",
            [("first", text("ab")), ("second", text("c"))],
            r#"(["ab" "c"] text-concatenate ?r)"#,
            r#""abc""#,
        ),
        (
            "text/common-suffix-length",
            [("of", text("sing")), ("with", text("ring"))],
            r#"({:compare "sing" :with "ring"} text-common-suffix-length ?r)"#,
            "3",
        ),
        (
            "text/suffix",
            [
                ("of", text("singing")),
                ("length", json!({ "natural:": 3 })),
            ],
            r#"({:text "singing" :length 3} text-suffix ?r)"#,
            r#""ing""#,
        ),
        (
            "coalesce",
            [("source", text("there")), ("fallback", text("none"))],
            r#"({:value "there" :default "none"} coalesce ?r)"#,
            r#""there""#,
        ),
    ]
}

/// The type of what each formula gives.
fn given(formula: &str) -> &'static str {
    match formula {
        "text/common-suffix-length" => "natural",
        _ if formula.starts_with("math") => "float",
        _ if formula.starts_with("boolean") => "boolean",
        _ => "text",
    }
}

/// The one rule `text` says, by its identity.
fn identity(text: &str) -> Result<Entity> {
    let mut analyzer = Analyzer::new()?;
    analyzer.land(&check(&analyzer, CONCEPTS));
    let checked = check(&analyzer, text);
    if let Some(refused) = checked.refusals().next() {
        bail!("{text}: {:?}", refused.refusal);
    }
    match checked.steps() {
        [Step::Deduce(rule)] => Ok(rule.this()),
        other => bail!("{text}: {other:?}"),
    }
}

/// Why `text` is refused.
fn refused(text: &str) -> Result<String> {
    let mut analyzer = Analyzer::new()?;
    analyzer.land(&check(&analyzer, CONCEPTS));
    let checked = check(&analyzer, text);
    match checked.refusals().next().map(|form| form.refusal.clone()) {
        Some(Some(Error::Refused(why))) => Ok(why),
        other => bail!("{text}: {other:?}"),
    }
}

fn rule(premise: &str) -> String {
    format!("(rule (deduce (?t :n/r ?r)) (?t :n/a _) {premise})")
}

/// What each formula gives of two values that are not alike, and the same of
/// the rule 0.5 stored, which names them by the engine's cells, once it is
/// migrated.
#[dialog_common::test]
async fn it_keeps_which_is_which_of_a_rule_0_5_stored() -> Result<()> {
    for (formula, cells, written, expected) in uneven() {
        let as_type = given(formula);
        let concepts = CONCEPTS.replace(
            ":the xyz.n/r :as any",
            &format!(":the xyz.n/r :as {as_type}"),
        );
        let fact = "(assert (t:1 :n/a 1))";
        let mut answers = Vec::new();

        let mut today = Notebook::open().await?;
        today.submit(&concepts).await?;
        today.submit(fact).await?;
        today.submit(&rule(written)).await?;
        answers.push(today.submitted("(select (?t :n/r ?r))").await?.0);

        let named = |name: &str| json!({ "?": { "name": name } });
        let mut given = serde_json::Map::from_iter([("is".to_string(), named("v"))]);
        given.extend(cells.map(|(cell, held)| (cell.to_string(), held)));
        let body = json!({
            "format": 3,
            "rule": {
                "deduce": { "with": { "v": { "the": "xyz.n/r", "as": format!("{as_type}:") } } },
                "when": [
                    {
                        "assert": { "with": { "is": { "the": "xyz.n/a" } } },
                        "where": { "this": named("this"), "is": named("is") }
                    },
                    { "assert": formula, "where": given }
                ]
            }
        });
        let mut earlier = Notebook::open().await?;
        earlier.submit(&concepts).await?;
        earlier.submit(fact).await?;
        let mut arrived = Changes::new();
        dialog_query::AttributeStatement {
            the: dialog_query::Relation::from("dialog.rule/source".parse::<Relation>()?),
            of: "rule:4NRVchUddVecy2WLPdHgXY87B2b8K8TPgn3BCLQMsJjv".parse()?,
            is: Value::Bytes(serde_ipld_dagcbor::to_vec(&body)?),
            cardinality: None,
        }
        .assert(&mut arrived);
        dialog_repository::helpers::arrive(&earlier.branch, &earlier.operator, arrived).await?;
        earlier.branch.refresh(&earlier.operator).await?;
        let migrated = earlier.branch.migrate().perform(&earlier.operator).await?;
        assert_eq!(
            migrated.rules.reinstalled.len(),
            1,
            "{formula}: {migrated:?}"
        );
        earlier.branch.refresh(&earlier.operator).await?;
        earlier.reopen(&[&concepts])?;
        answers.push(earlier.submitted("(select (?t :n/r ?r))").await?.0);

        for answer in answers {
            assert_eq!(answer, [format!("(t:1 :n/r {expected})")], "{formula}");
        }
    }
    Ok(())
}

/// The order of a list is part of the rule, also where the formula gives the
/// same in both.
#[dialog_common::test]
fn it_tells_the_two_orders_of_a_list_apart() -> Result<()> {
    for name in [
        "math-sum",
        "math-difference",
        "math-product",
        "math-quotient",
        "math-modulo",
    ] {
        let read = "(?t :n/a (float ?a)) (?t :n/b (float ?b))";
        let rule = |list: &str| {
            identity(&format!(
                "(rule (deduce (?t :n/r ?r)) {read} ({list} {name} ?r))"
            ))
        };
        assert_ne!(rule("[?a ?b]")?, rule("[?b ?a]")?, "{name}");
    }
    Ok(())
}

/// A list of one or of three, a name that isn't the formula's and a pair that
/// isn't written out are refused, with what the formula takes.
#[dialog_common::test]
fn it_refuses_any_other_number_of_values() -> Result<()> {
    for input in [
        "[?a]",
        "[?a ?a ?a]",
        "[1]",
        "[1 2 3]",
        "[]",
        "[?a ... _]",
        "{:a ?a :b ?a}",
        "{:of ?a}",
        "?a",
    ] {
        for name in ["math-sum", "text-concatenate", "collection-concatenate"] {
            let why = refused(&format!(
                "(rule (deduce (?t :n/r ?r)) (?t :n/a ?a) ({input} {name} ?r))"
            ))?;
            for part in [
                "takes two values, in a list",
                &format!("([?a ?b] {name} ?r)"),
            ] {
                assert!(why.contains(part), "{input} {name}: {why}");
            }
        }
    }
    for input in [
        "[?a 1]",
        "{:value ?a}",
        "{:value ?a :default 1 :other 2}",
        "?a",
    ] {
        let why = refused(&format!(
            "(rule (deduce (?t :n/r ?r)) (?t :n/a ?a) ({input} coalesce ?r))"
        ))?;
        assert!(
            why.contains("`({:value ?a :default ?b} coalesce ?r)`"),
            "{input}: {why}"
        );
    }
    Ok(())
}

/// The names the values had before are refused with the line to write.
#[dialog_common::test]
fn it_shows_the_line_to_write_for_the_names_before() -> Result<()> {
    for (before, now) in [
        ("({:of ?a :with 1} math-sum ?r)", "([?a 1] math-sum ?r)"),
        (
            "({:subtract ?a :of 9} math-difference ?r)",
            "([9 ?a] math-difference ?r)",
        ),
        (
            "({:by ?a :of 9} math-quotient ?r)",
            "([9 ?a] math-quotient ?r)",
        ),
        ("({:of ?a :by 9} math-modulo ?r)", "([?a 9] math-modulo ?r)"),
        (
            "({:left ?a :right true} boolean-and ?r)",
            "([?a true] boolean-and ?r)",
        ),
        (
            "({:second ?a :first \"x\"} text-concatenate ?r)",
            "([\"x\" ?a] text-concatenate ?r)",
        ),
        (
            "({:of ?a :length 3} text-suffix ?r)",
            "({:text ?a :length 3} text-suffix ?r)",
        ),
        (
            "({:source ?a :fallback 0} coalesce ?r)",
            "({:value ?a :default 0} coalesce ?r)",
        ),
    ] {
        let rule = |premise: &str| format!("(rule (deduce (?t :n/r ?r)) (?t :n/a ?a) {premise})");
        let why = refused(&rule(before))?;
        assert!(
            why.contains(&format!("so write `{now}`")),
            "{before}: {why}"
        );
        identity(&rule(now))?;
    }
    Ok(())
}

/// A rule a peer stored with a list of another length, or with the names of an
/// earlier build, is set aside and reported, and every other rule and fact
/// answers as before.
#[dialog_common::test]
async fn it_sets_aside_a_stored_rule_with_other_arguments() -> Result<()> {
    for input in [
        "[?1]",
        "[?1 1 1]",
        "{:of ?1 :with 1}",
        "{:value ?1 :default 1}",
        "?1",
    ] {
        let mut notebook = Notebook::open().await?;
        notebook.submit(CONCEPTS).await?;
        notebook.submit("(assert (t:1 :n/a 1))").await?;
        notebook
            .submit("(rule (deduce (?t :n/kept ?r)) (?t :n/a (integer ?a)) ([?a 1] math-sum ?r))")
            .await?;
        let body = value(&format!(
            "(deduce {{:version \"1\"
                       :when #{{(_ dialog/claim-one {{:the :xyz.n/a :of ?0 :is (integer ?1)}})
                                ({input} dialog/math-sum ?2)}}
                       :assert #{{(_ dialog/claim-one {{:the :xyz.n/r :of ?0 :is (integer ?2)}})}}}})",
        ));
        let name = body.reference().as_bytes().to_base58();
        let of: Entity = format!("deduce:1:{name}").parse()?;
        let mut arrived = Changes::new();
        for (the, is) in [
            ("dialog.rule/source", body),
            ("dialog.rule/derives", Value::Entity("on:xyz.n/r".parse()?)),
        ] {
            arrived.associate(the.parse()?, of.clone(), is, Cardinality::Many);
        }
        dialog_repository::helpers::arrive(&notebook.branch, &notebook.operator, arrived).await?;
        notebook.branch.refresh(&notebook.operator).await?;
        notebook.reopen(&[CONCEPTS])?;

        notebook.submit("(assert (t:2 :n/a 2))").await?;
        let (rows, _) = notebook.submitted("(select (?t :n/kept ?r))").await?;
        assert_eq!(
            rows.into_iter().collect::<BTreeSet<_>>(),
            BTreeSet::from(["(t:1 :n/kept 2)".into(), "(t:2 :n/kept 3)".into()]),
            "{input}"
        );
        let (rows, _) = notebook.submitted("(select (?t :n/r ?r))").await?;
        assert!(rows.is_empty(), "{input}: {rows:?}");
        let (rows, _) = notebook
            .submitted("(select (?on :rule/quarantined* ?rule))")
            .await?;
        assert_eq!(rows.len(), 1, "{input}: {rows:?}");
        assert!(rows[0].contains(&of.to_string()), "{input}: {rows:?}");
    }
    Ok(())
}

/// A macro an earlier build stored writes the names before. A use of it is
/// refused and says what to write, and nothing else stops.
#[dialog_common::test]
async fn it_refuses_only_the_use_of_a_stored_macro_with_the_names_before() -> Result<()> {
    const MACRO: &str = "(rule (deduce (?f :syntax-expansion* `(rule (deduce (?t ?out ?r))
             (?t :n/a (integer ?a)) ({:of ?a :subtract 1} math-difference ?r))))
           (?f :syntax-form `(app/before ?out)))";
    let trees = |text: &str| -> Result<Vec<Syntax>> {
        let forms = read(text)?;
        Ok(forms
            .iter()
            .map(Syntax::try_from)
            .collect::<Result<_, _>>()?)
    };
    let mut arrived = Changes::new();
    stored(&trees(MACRO)?.remove(0), &trees(CONCEPTS)?)?.assert(&mut arrived);
    let mut notebook = Notebook::open().await?;
    notebook.submit(CONCEPTS).await?;
    dialog_repository::helpers::arrive(&notebook.branch, &notebook.operator, arrived).await?;
    notebook.branch.refresh(&notebook.operator).await?;
    notebook.reopen(&[CONCEPTS])?;
    notebook.submit("(assert (t:1 :n/a 5))").await?;
    let Err(error) = notebook.submitted("(app/before :n/r)").await else {
        bail!("the use is taken");
    };
    let Some(Error::Refused(why)) = error.downcast_ref() else {
        bail!("{error:#}");
    };
    for part in [
        "app/before",
        "`math-difference` takes [?a ?b]",
        " 1] math-difference",
    ] {
        assert!(why.contains(part), "{why}");
    }
    let (rows, _) = notebook.submitted("(select (?t :n/a ?a))").await?;
    assert_eq!(rows, ["(t:1 :n/a 5)"]);
    Ok(())
}
