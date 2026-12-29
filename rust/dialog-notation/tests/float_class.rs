//! What reaches a `float` field, and a field of a narrower type than what
//! it is read as: a formula's result concluded into a `float` field, a
//! wider number's refused in a sized one, `unless` in a view, and a
//! subscription a peer's fact arrives in.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

const CLAIMS: &str = r#"
(concept :src/f2 :the xyz.src/f2 :as float)
(concept :src/f :the xyz.src/f :as float)
(concept :src/n :the xyz.src/n :as natural)
(concept :src/n16 :the xyz.src/n16 :as natural16)
(concept :dst/n8 :the xyz.dst/n8 :as natural8)
(concept :wide/n :the xyz.dst/n8 :as natural)
(concept :dst/f2 :the xyz.dst/f2 :as float)
(concept :dst/g2 :the xyz.dst/g2 :as float)
(concept :wide/f :the xyz.dst/f2 :as float)
(concept :wide/g :the xyz.dst/g2 :as float)
(concept :app/title :the xyz.app/title :as text)
(concept :app/page :the xyz.app/page :as {:html any})
(concept :app/n :the xyz.app/n :as {:n natural8})"#;

/// The refusals of `document` checked after [`CLAIMS`], views drawn by
/// the html policies.
fn refusals(document: &str) -> Vec<dialog_notation::Error> {
    let analyzer = dialog_notation::Analyzer::new()
        .expect("an analyzer")
        .with_policies(dialog_html::policies());
    dialog_notation::compiler::check(&analyzer, &format!("{CLAIMS}\n{document}"))
        .refusals()
        .filter_map(|said| said.refusal.clone())
        .collect()
}

/// A notebook holding [`CLAIMS`] and then each of `steps`, none refused.
async fn notebook(steps: &[&str]) -> Result<Notebook> {
    let mut notebook = Notebook::open_with(dialog_html::policies()).await?;
    notebook.submit(CLAIMS).await?;
    for step in steps {
        let (_, said) = notebook.submit(step).await?;
        assert!(
            said.iter().all(|said| said.refusal.is_none()),
            "{step}: {said:?}"
        );
    }
    Ok(notebook)
}

/// The subjects of `rows`, sorted.
fn subjects(rows: &[String]) -> Vec<String> {
    let mut subjects: Vec<String> = rows
        .iter()
        .filter_map(|row| {
            row.trim_start_matches('(')
                .split_whitespace()
                .next()
                .map(str::to_string)
        })
        .collect();
    subjects.sort();
    subjects
}

/// Write `the` of `of` as `is` through the engine's own spelling, as a
/// peer's fact arrives, past the checked claim.
async fn planted(notebook: &Notebook, the: &str, of: &str, is: dialog_query::Value) -> Result<()> {
    let statement = dialog_query::AttributeStatement {
        the: dialog_query::attribute::Relation::from(dialog_corpus::Relation::try_from(
            the.to_string(),
        )?),
        of: of.parse::<dialog_query::Entity>()?,
        is,
        cardinality: Some(dialog_query::Cardinality::One),
    };
    notebook
        .branch
        .transact(|transaction| {
            let statement = statement.clone();
            async move { Ok::<_, dialog_repository::CommitError>(transaction.assert(statement)) }
        })
        .perform(&notebook.operator)
        .await?;
    notebook.branch.refresh(&notebook.operator).await?;
    Ok(())
}

/// What `read`, a select of one row, answers, as written.
async fn one(notebook: &mut Notebook, read: &str) -> Result<String> {
    let (rows, _) = notebook.submit(read).await?;
    match rows.as_slice() {
        [row] => Ok(row.clone()),
        rows => anyhow::bail!("{read}: {rows:?}"),
    }
}

/// A sum concluded into a `float` field, by a `deduce` and by an
/// inductive rule, is the sum, as a read through another claim of the same
/// attribute sees.
#[dialog_common::test]
async fn it_keeps_a_formula_result_concluded_into_a_float_field() -> Result<()> {
    let mut notebook = notebook(&[
        "(rule (deduce (?p :dst/f2 ?y)) (?p :src/f2 ?x) ({:of ?x :with 0.1} math-sum ?y))",
        "(induce {:when   #{(?p :src/f2 ?x)
                            ({:of ?x :with 0.1} math-sum ?y)}
                  :assert #{(?p :dst/g2 ?y)}})",
        "(assert (x:1 :src/f2 0.5))",
    ])
    .await?;
    for read in [
        "(select (?p :wide/f ?v))",
        "(select (?p :wide/g ?v))",
        "(select (?p :dst/f2 ?v))",
        "(select (?p :dst/g2 ?v))",
    ] {
        let row = one(&mut notebook, read).await?;
        assert!(row.ends_with(" 0.6)"), "{read}: {row}");
    }
    let (rows, _) = notebook.submit("(select (?p :dst/g2 0.6))").await?;
    assert_eq!(subjects(&rows), ["x:1"]);
    Ok(())
}

/// A value read from a `natural` or a `natural16` field is no `natural8`: a
/// wider type does not flow into a narrower one (the maintainer,
/// 2026-12-14: "Yeah wider type can't flow int narrower one so your A").
/// Concluded into a `natural8` field by a `deduce` or an inductive rule,
/// asserted as a `natural8` command's field by an inductive rule, or sent
/// as one by a view's handler, it is `Error::Mistyped` at the check, naming
/// the variable, the field's type and the read's, and nothing of the
/// document is kept: no fact is concluded and no page drawn.
#[dialog_common::test]
async fn it_refuses_a_wider_read_flowing_into_a_sized_field() -> Result<()> {
    for (read, wider) in [
        ("(?p :src/n ?x)", "natural"),
        ("(?p :src/n16 ?x)", "natural16"),
    ] {
        for document in [
            format!("(rule (deduce (?p :dst/n8 ?x)) {read})"),
            format!("(induce {{:when #{{{read}}} :assert #{{(?p :dst/n8 ?x)}}}})"),
            format!("(induce {{:when #{{{read}}} :assert #{{(?p :app/n! {{:n ?x}})}}}})"),
            format!(
                "(view/html (?p :app/page [:button {{:onclick (:app/n! {{:n ?x}})}} \"go\"]) \
                 {read})"
            ),
        ] {
            let refused = refusals(&document);
            assert!(
                matches!(refused.as_slice(), [dialog_notation::Error::Mistyped(mistyped)]
                    if mistyped.variable == "?x" && mistyped.declared == "natural8"
                        && mistyped.bound == wider),
                "{document}: {refused:?}"
            );
            let mut notebook = notebook(&["(assert (x:1 :src/n 1)) (assert (x:1 :src/n16 1)) \
                 (assert (x:1 :app/title \"a\"))"])
            .await?;
            let submitted = notebook.submit(&document).await;
            assert!(
                matches!(
                    submitted
                        .as_ref()
                        .map_err(|error| error.downcast_ref::<dialog_notation::Error>()),
                    Err(Some(dialog_notation::Error::Mistyped(_)))
                ),
                "{document}: {submitted:?}"
            );
            for after in ["(select (?p :wide/n ?v))", "(select (?p :app/page ?h))"] {
                let (rows, _) = notebook.submit(after).await?;
                assert!(rows.is_empty(), "{document} then {after}: {rows:?}");
            }
        }
    }
    Ok(())
}

/// A view's `unless`, of a pattern of a number written out and of each
/// comparison with one, reads a peer's float under a `float` claim as a
/// select and a rule do.
#[dialog_common::test]
async fn it_reads_a_peers_float_under_unless_in_a_view() -> Result<()> {
    let views = [
        ("(unless (?p :dst/f2 0.1))", vec!["x:2", "x:3"]),
        ("(?p :dst/f2 ?v) (unless (?v = 0.1))", vec!["x:2"]),
        ("(?p :dst/f2 ?v) (unless (?v <= 0.1))", vec!["x:2"]),
        ("(?p :dst/f2 ?v) (unless (?v > 0.1))", vec!["x:1"]),
    ];
    for (premises, answer) in views {
        let view =
            format!("(view/html (?p :app/page [:b \"kept\"]) (?p :app/title ?t) {premises})");
        let notebook_steps = [
            "(assert (x:1 :app/title \"a\")) (assert (x:2 :app/title \"b\")) (assert (x:3 :app/title \"c\"))",
            "(assert (x:2 :dst/f2 0.5))",
            view.as_str(),
        ];
        let mut notebook = notebook(&notebook_steps).await?;
        planted(
            &notebook,
            "xyz.dst/f2",
            "x:1",
            dialog_query::Value::Float(0.1),
        )
        .await?;
        let (rows, _) = notebook.submit("(select (?p :app/page ?v))").await?;
        assert_eq!(subjects(&rows), answer, "{view}: {rows:?}");
    }
    Ok(())
}

/// A subscription of a view reading a pattern of `0.1` under a `float`
/// claim draws a peer's `0.1` when it arrives, and takes it away when the
/// peer's fact is succeeded by another value.
#[dialog_common::test]
async fn it_draws_a_peers_float_arriving_in_a_subscription() -> Result<()> {
    let mut notebook = notebook(&[
        "(view/html (?p :app/page [:b \"kept\"]) (?p :dst/f2 0.1))",
        "(assert (x:1 :app/title \"a\"))",
    ])
    .await?;
    let mut page = notebook
        .page(
            "(select (x:1 :app/page {:html ?h}))",
            dialog_html::StringHost::default(),
        )
        .await?;
    notebook.frame(&mut page).await?;
    assert!(!page.html.host().html().contains("kept"), "nothing yet");
    planted(
        &notebook,
        "xyz.dst/f2",
        "x:1",
        dialog_query::Value::Float(0.1),
    )
    .await?;
    notebook.frame(&mut page).await?;
    assert!(
        page.html.host().html().contains("<b>kept</b>"),
        "arrived: {}",
        page.html.host().html()
    );
    planted(
        &notebook,
        "xyz.dst/f2",
        "x:1",
        dialog_query::Value::Float(0.5),
    )
    .await?;
    notebook.frame(&mut page).await?;
    assert!(
        !page.html.host().html().contains("kept"),
        "succeeded: {}",
        page.html.host().html()
    );
    Ok(())
}
