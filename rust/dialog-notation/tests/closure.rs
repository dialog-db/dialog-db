//! The closure of a definition's equalities (the maintainer, 2026-12-02:
//! "query / rule where body has `(= ?display :tui)` or `(= :tui
//! ?display)` should lift `:tui` into a head so different spelling does
//! not affect identity or cause override", and "We should handle
//! multiple assignment steps also, e.g. `(= ?d1 :tui) (= ?d2 ?d1)
//! (= ?display ?d2)`"). A head parameter that a chain of the body's
//! equalities ties to a constant is that head constant: every spelling
//! is one rule, of one identity. Only a positive `==` of the body's own
//! conjunction ties; a formula, a comparison and a negation do not.

#![allow(deprecated)]

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_notation::{Analyzer, Error, Step, check};
use dialog_query::DeductiveRule;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

/// Two things, one of size 3 and one of size 30.
const SIZES: &str = r#"
    (concept (thing ?x size: ?n)
      (xyz.thing/size of: ?x is: ?n as: :integer cardinality: :one))
    (assert (xyz.thing/size of: thing:a is: 3 as: :integer cardinality: :one))
    (assert (xyz.thing/size of: thing:b is: 30 as: :integer cardinality: :one))
"#;

/// The rule of a small thing's label on the terminal, its head and the
/// rest of its body as `head` and `body` say.
fn small(head: &str, body: &str) -> String {
    format!(
        "(rule (thing/label ?x is: ?n {head})
           (xyz.thing/size of: ?x is: ?n as: :integer cardinality: :one)
           (< ?n : 10)
           {body})"
    )
}

/// The deductive rules `document` compiles to, beside `SIZES`, or the
/// first refusal.
fn rules(document: &str) -> Result<Vec<DeductiveRule>, Error> {
    let checked = check(
        &mut Analyzer::new()
            .map_err(|error| Error::Refused(format!("{error}")))?
            .with_policies(dialog_html::policies()),
        &format!("{SIZES}\n{document}"),
    );
    if let Some(refused) = checked.refusals().next() {
        return Err(refused
            .refusal
            .clone()
            .unwrap_or_else(|| Error::Refused(refused.message.clone())));
    }
    Ok(checked
        .steps()
        .iter()
        .filter_map(|step| match step {
            Step::Deduce(rule) => Some((**rule).clone()),
            _ => None,
        })
        .collect())
}

/// The identity of the one rule `document` compiles to.
fn identity(document: &str) -> Result<String> {
    let rules = rules(document)?;
    anyhow::ensure!(rules.len() == 1, "one rule: {rules:?}");
    Ok(rules[0].this().to_string())
}

/// What a notebook holding `SIZES` and `document` answers to `ask`.
async fn answered(document: &str, ask: &str) -> Result<Vec<String>> {
    let mut notebook = Notebook::open_with(session::renderers()).await?;
    notebook.submit(SIZES).await?;
    notebook.submit(document).await?;
    Ok(notebook.submit(ask).await?.0)
}

/// `display: :tui` in the head, and `(== ?d is: :tui)` or
/// `(== :tui is: ?d)` in the body with `display: ?d` in the head, are one
/// rule: one identity, and one answer to every ask.
#[dialog_common::test]
async fn it_lifts_a_body_equality_with_a_constant_into_the_head() -> Result<()> {
    let spellings = [
        small("display: :tui", ""),
        small("display: ?d", "(== ?d is: :tui)"),
        small("display: ?d", "(== :tui is: ?d)"),
    ];
    let head = identity(&spellings[0])?;
    for spelling in &spellings[1..] {
        assert_eq!(identity(spelling)?, head, "{spelling}");
    }
    for spelling in &spellings {
        for (ask, answer) in [
            (
                "(select (thing/label ?x is: ?n display: ?d))",
                vec!["(thing/label thing:a display: :tui is: 3)"],
            ),
            (
                "(select (thing/label ?x is: ?n display: :tui))",
                vec!["(thing/label thing:a display: :tui is: 3)"],
            ),
            ("(select (thing/label ?x is: ?n display: :gui))", Vec::new()),
        ] {
            assert_eq!(answered(spelling, ask).await?, answer, "{spelling}: {ask}");
        }
    }
    Ok(())
}

/// A chain of equalities ties the head parameter to the constant through
/// variables of the body's own, in either order of each equality, and is
/// the head constant all the same.
#[dialog_common::test]
fn it_lifts_a_chain_of_equalities_into_the_head() -> Result<()> {
    let head = identity(&small("display: :tui", ""))?;
    for chain in [
        "(== ?d1 is: :tui) (== ?d2 is: ?d1) (== ?d is: ?d2)",
        "(== :tui is: ?d1) (== ?d1 is: ?d2) (== ?d2 is: ?d)",
        "(== ?d is: ?d2) (== ?d2 is: ?d1) (== ?d1 is: :tui)",
        "(== ?d is: ?d1) (== ?d1 is: :tui)",
    ] {
        assert_eq!(identity(&small("display: ?d", chain))?, head, "{chain}");
    }
    Ok(())
}

/// A head parameter tied to two constants is never bound: the rule is
/// refused, naming both and the variables that join them.
#[dialog_common::test]
fn it_refuses_a_head_parameter_tied_to_two_constants() -> Result<()> {
    for chain in [
        "(== ?d is: :tui) (== ?d is: :gui)",
        "(== ?d is: ?e) (== ?e is: :tui) (== ?d is: :gui)",
    ] {
        let refused = rules(&small("display: ?d", chain));
        assert!(
            matches!(
                &refused,
                Err(Error::Refused(why)) if why.contains(":tui") && why.contains(":gui") && why.contains("?d")
            ),
            "{chain}: {refused:?}"
        );
    }
    let refused = rules(&small("display: :gui", "(== :tui is: ?e) (== ?e is: :gui)"));
    assert!(
        matches!(&refused, Err(Error::Refused(why)) if why.contains(":tui") && why.contains(":gui")),
        "{refused:?}"
    );
    Ok(())
}

/// Only a positive equality of the body's own conjunction ties: an
/// equality under `unless` tests, a formula computes, a comparison
/// compares, and none of them makes the head parameter a constant. Each
/// is a rule of its own identity.
#[dialog_common::test]
fn it_lifts_nothing_through_a_negation_a_formula_or_a_comparison() -> Result<()> {
    let head = identity(&small("display: :tui", ""))?;
    for body in [
        "(== ?d is: ?n) (unless (== ?d is: :tui))",
        "(+ ?n : 1 is: ?d)",
        "(== ?d is: ?n) (!= ?d is: 4)",
        "(== ?d is: ?n) (<= ?d : 9)",
    ] {
        let rules = rules(&small("display: ?d", body))?;
        assert_eq!(rules.len(), 1, "{body}");
        assert_ne!(rules[0].this().to_string(), head, "{body}");
    }
    Ok(())
}

/// Two variables of the body's own tied by an equality are one variable:
/// two spellings that differ only in the names of their intermediates,
/// or in having one, are one rule.
#[dialog_common::test]
fn it_reads_two_tied_variables_of_the_body_as_one() -> Result<()> {
    let direct = identity(&small("display: :tui", "(< ?n : 9)"))?;
    for body in ["(== ?m is: ?n) (< ?m : 9)", "(== ?n is: ?k) (< ?k : 9)"] {
        assert_eq!(identity(&small("display: :tui", body))?, direct, "{body}");
    }
    Ok(())
}

/// A constant tied to a variable whose type it is not of is refused,
/// naming the constant: a size is an integer, and no text is one.
#[dialog_common::test]
fn it_refuses_a_constant_of_another_type_than_its_variable() -> Result<()> {
    let refused = rules(&small("display: :tui", "(== ?n is: \"three\")"));
    assert!(
        matches!(&refused, Err(Error::Refused(why)) if why.contains("three")),
        "{refused:?}"
    );
    Ok(())
}

/// The identity of the rule a select of `query` installs, the query
/// defined as `definition` beside `SIZES`.
fn query_identity(definition: &str) -> Result<String> {
    let checked = check(
        &mut Analyzer::new()?.with_policies(dialog_html::policies()),
        &format!("{SIZES}\n{definition}\n(select (thing/small ?x is: ?n display: :tui))"),
    );
    anyhow::ensure!(
        checked.refusals().next().is_none(),
        "{:?}",
        checked.diagnostics()
    );
    let rules: Vec<String> = checked
        .steps()
        .iter()
        .flat_map(|step| match step {
            Step::Select(selection) => selection
                .queries
                .iter()
                .filter_map(|query| query.rule.as_ref().map(|rule| rule.this().to_string()))
                .collect(),
            Step::Query(query) => query
                .rule
                .iter()
                .map(|rule| rule.this().to_string())
                .collect(),
            _ => Vec::new(),
        })
        .collect();
    anyhow::ensure!(rules.len() == 1, "one rule: {rules:?}");
    Ok(rules[0].clone())
}

/// Two definitions that differ only by a redundant chain lower to the
/// same engine rule: its entity, `this`, is one, for a rule and for a
/// query a select installs.
#[dialog_common::test]
fn it_installs_one_rule_of_definitions_apart_only_by_a_redundant_chain() -> Result<()> {
    assert_eq!(
        identity(&small("display: ?d", "(== ?d is: :tui)"))?,
        identity(&small(
            "display: ?d",
            "(== ?d is: ?e) (== ?e is: ?f) (== :tui is: ?f)"
        ))?
    );
    let query = |head: &str, body: &str| {
        format!(
            "(query (thing/small ?x is: ?n {head})
               (xyz.thing/size of: ?x is: ?n as: :integer cardinality: :one)
               (< ?n : 10)
               {body})"
        )
    };
    let plain = query_identity(&query("display: :tui", ""))?;
    for (head, body) in [
        ("display: ?d", "(== ?d is: :tui)"),
        ("display: ?d", "(== ?d is: ?e) (== :tui is: ?e)"),
        ("display: :tui", "(== ?m is: ?n) (< ?m : 20)"),
    ] {
        let chained = query_identity(&query(head, body))?;
        if body.contains("?m") {
            assert_eq!(
                chained,
                query_identity(&query("display: :tui", "(< ?n : 20)"))?,
                "{body}"
            );
        } else {
            assert_eq!(chained, plain, "{head} {body}");
        }
    }
    Ok(())
}
