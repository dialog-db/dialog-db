//! A `float32` field holds its nearest value of whatever number of a
//! size inferred reaches it, and refuses a value of a wider type
//! declared; a read through a `float32` claim answers a number written
//! out as the stored value read as a `float32` compared with the number's
//! nearest `float32`: the class the second legacy re-review's probes
//! (`float32_rereview.rs`) are cases of, at its other cases. A formula's
//! result concluded into a `float32` field, a `float` field's value
//! refused there, a peer's unrounded value either side of where it reads
//! as another `float32`, `unless` in a view, and a subscription a peer's
//! unrounded fact arrives in.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

const CLAIMS: &str = r#"
(claim (:src/f32 float32) :xyz.src/f32)
(claim (:src/f float) :xyz.src/f)
(claim (:src/f64 float64) :xyz.src/f64)
(claim (:dst/f32 float32) :xyz.dst/f32)
(claim (:dst/g32 float32) :xyz.dst/g32)
(claim (:wide/f float) :xyz.dst/f32)
(claim (:wide/g float) :xyz.dst/g32)
(claim (:p/a float32) :xyz.p/a)
(claim (:p/b float32) :xyz.p/b)
(claim (:hit/a natural) :xyz.hit/a)
(claim (:hit/b natural) :xyz.hit/b)
(claim (:app/title text) :xyz.app/title)
(claim (:app/page {:html any}) :xyz.app/page)
(claim (:app/f {:f float32}) :xyz.app/f)"#;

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

/// A sum concluded into a `float32` field, by a `deduce` and by an
/// inductive rule, is the sum's nearest `float32`: `0.5` and `0.1` sum
/// to `0.6`, which the field holds as `0.6000000238418579`, as a read
/// through a wider claim of the same attribute sees.
#[dialog_common::test]
async fn it_keeps_a_formula_result_concluded_into_a_float32_field_as_its_nearest() -> Result<()> {
    let mut notebook = notebook(&[
        "(deduce (?p :dst/f32 ?y) (?p :src/f32 ?x) ({:of ?x :with 0.1} math/sum ?y))",
        "(induce {:when   #{(?p :src/f32 ?x)
                            ({:of ?x :with 0.1} math/sum ?y)}
                  :assert #{(?p :dst/g32 ?y)}})",
        "(assert (x:1 :src/f32 0.5))",
    ])
    .await?;
    for read in [
        "(select (?p :wide/f ?v))",
        "(select (?p :wide/g ?v))",
        "(select (?p :dst/f32 ?v))",
        "(select (?p :dst/g32 ?v))",
    ] {
        let row = one(&mut notebook, read).await?;
        assert!(row.ends_with(" 0.6000000238418579)"), "{read}: {row}");
    }
    let (rows, _) = notebook.submit("(select (?p :dst/g32 0.6))").await?;
    assert_eq!(subjects(&rows), ["x:1"]);
    Ok(())
}

/// A value read from a `float` or a `float64` field is no `float32`: a
/// wider type does
/// not flow into a narrower one (the maintainer, 2026-12-14: "Yeah wider
/// type can't flow int narrower one so your A"). Concluded into a
/// `float32` field by a `deduce` or an inductive rule, asserted
/// as a `float32` command's field by an inductive rule, or sent as one by
/// a view's handler, it is `Error::Mistyped` at the check, naming the
/// variable, the field's type and the read's, and nothing of the
/// document is kept: no fact is concluded and no page drawn.
#[dialog_common::test]
async fn it_refuses_a_float_read_flowing_into_a_float32_field() -> Result<()> {
    for (read, wider) in [("(?p :src/f ?x)", "float"), ("(?p :src/f64 ?x)", "float64")] {
        for document in [
            format!("(deduce (?p :dst/f32 ?x) {read})"),
            format!("(induce {{:when #{{{read}}} :assert #{{(?p :dst/g32 ?x)}}}})"),
            format!("(induce {{:when #{{{read}}} :assert #{{(?p :app/f! {{:f ?x}})}}}})"),
            format!(
                "(view/html (?p :app/page [:button {{:onclick (:app/f! {{:f ?x}})}} \"go\"]) \
                 {read})"
            ),
        ] {
            let refused = refusals(&document);
            assert!(
                matches!(refused.as_slice(), [dialog_notation::Error::Mistyped(mistyped)]
                    if mistyped.variable == "?x" && mistyped.declared == "float32"
                        && mistyped.bound == wider),
                "{document}: {refused:?}"
            );
            let mut notebook =
                notebook(&["(assert (x:1 :src/f 0.1)) (assert (x:1 :src/f64 0.1)) \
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
            for after in [
                "(select (?p :wide/f ?v))",
                "(select (?p :wide/g ?v))",
                "(select (?p :app/page ?h))",
            ] {
                let (rows, _) = notebook.submit(after).await?;
                assert!(rows.is_empty(), "{document} then {after}: {rows:?}");
            }
        }
    }
    Ok(())
}

/// A peer's 64-bit values just inside and just past each bound of the
/// numbers that read as a `float32` `c`, the midpoints to `c`'s
/// neighbours, under a `float32` claim: every read of `c` written out,
/// a pattern of it (an index lookup), `=`, `!=`, `<=`, `>=`, a rule
/// with it in its body and `unless` of the pattern, answers the values
/// whose nearest `float32` is `c`, ties to even. `0.1`'s `float32` is
/// odd, so both its midpoints read as its neighbours; `0.5`'s is even,
/// so both read as `0.5`.
#[dialog_common::test]
async fn it_reads_a_peers_value_either_side_of_a_float32_bound_as_its_nearest() -> Result<()> {
    for (relation, literal) in [(":p/a", "0.1"), (":p/b", "0.5")] {
        let the = format!("xyz.{}", relation.trim_start_matches(':'));
        let c = literal.parse::<f32>()?;
        let up = f64::from(f32::from_bits(c.to_bits() + 1));
        let down = f64::from(f32::from_bits(c.to_bits() - 1));
        let upper = (f64::from(c) + up) / 2.0;
        let lower = (f64::from(c) + down) / 2.0;
        let values: Vec<f64> = vec![
            f64::from_bits(lower.to_bits() - 1),
            lower,
            f64::from_bits(lower.to_bits() + 1),
            f64::from(c),
            f64::from_bits(upper.to_bits() - 1),
            upper,
            f64::from_bits(upper.to_bits() + 1),
        ];
        let mut notebook = notebook(&[
            &format!("(deduce (?p :hit/a 1) (?p {relation} {literal}))"),
            &format!("(deduce (?p :hit/b 1) (?p {relation} ?v) (?v = {literal}))"),
        ])
        .await?;
        let mut held = Vec::new();
        let mut others = Vec::new();
        let mut below = Vec::new();
        let mut above = Vec::new();
        for (at, value) in values.iter().enumerate() {
            let subject = format!("x:{}", at + 1);
            notebook
                .submit(&format!("(assert ({subject} :app/title \"{at}\"))"))
                .await?;
            planted(
                &notebook,
                &the,
                &subject,
                dialog_query::Value::Float(*value),
            )
            .await?;
            let read = *value as f32;
            match read == c {
                true => held.push(subject.clone()),
                false => others.push(subject.clone()),
            }
            if read <= c {
                below.push(subject.clone());
            }
            if read >= c {
                above.push(subject);
            }
        }
        assert_eq!(
            held.len(),
            if c.to_bits() % 2 == 0 { 5 } else { 3 },
            "{literal}"
        );
        let mut wrong = Vec::new();
        for (read, answer) in [
            (format!("(select (?p {relation} {literal}))"), &held),
            (
                format!("(select (?p {relation} ?v) (?v = {literal}))"),
                &held,
            ),
            (
                format!("(select (?p {relation} ?v) (unless (?v = {literal})))"),
                &others,
            ),
            (
                format!("(select (?p {relation} ?v) (?v <= {literal}))"),
                &below,
            ),
            (
                format!("(select (?p {relation} ?v) (?v >= {literal}))"),
                &above,
            ),
            ("(select (?p :hit/a ?n))".to_string(), &held),
            ("(select (?p :hit/b ?n))".to_string(), &held),
            (
                format!("(select (?p :app/title ?t) (unless (?p {relation} {literal})))"),
                &others,
            ),
        ] {
            let (rows, _) = notebook.submit(&read).await?;
            if &subjects(&rows) != answer {
                wrong.push(format!("{read}: {rows:?}, expected {answer:?}"));
            }
        }
        assert!(wrong.is_empty(), "{literal}:\n{}", wrong.join("\n"));
    }
    Ok(())
}

/// A view's `unless`, of a pattern of a number written out and of each
/// comparison with one, reads a peer's unrounded value under a
/// `float32` claim as the `float32` it reads as: the 64-bit `0.1` is the
/// `float32` `0.1` to it, as to a select and a rule.
#[dialog_common::test]
async fn it_reads_a_peers_unrounded_float_under_unless_in_a_view() -> Result<()> {
    let views = [
        ("(unless (?p :dst/f32 0.1))", vec!["x:2", "x:3"]),
        ("(?p :dst/f32 ?v) (unless (?v = 0.1))", vec!["x:2"]),
        ("(?p :dst/f32 ?v) (unless (?v <= 0.1))", vec!["x:2"]),
        ("(?p :dst/f32 ?v) (unless (?v > 0.1))", vec!["x:1"]),
    ];
    for (premises, answer) in views {
        let view =
            format!("(view/html (?p :app/page [:b \"kept\"]) (?p :app/title ?t) {premises})");
        let notebook_steps = [
            "(assert (x:1 :app/title \"a\")) (assert (x:2 :app/title \"b\")) (assert (x:3 :app/title \"c\"))",
            "(assert (x:2 :dst/f32 0.5))",
            view.as_str(),
        ];
        let mut notebook = notebook(&notebook_steps).await?;
        planted(
            &notebook,
            "xyz.dst/f32",
            "x:1",
            dialog_query::Value::Float(0.1),
        )
        .await?;
        let (rows, _) = notebook.submit("(select (?p :app/page ?v))").await?;
        assert_eq!(subjects(&rows), answer, "{view}: {rows:?}");
    }
    Ok(())
}

/// A subscription of a view reading a pattern of `0.1` under a
/// `float32` claim draws a peer's unrounded `0.1` when it arrives, as it
/// draws the `float32` `0.1` written through the claim, and takes it
/// away when the peer's fact is succeeded by another value.
#[dialog_common::test]
async fn it_draws_a_peers_unrounded_float_arriving_in_a_subscription() -> Result<()> {
    let mut notebook = notebook(&[
        "(view/html (?p :app/page [:b \"kept\"]) (?p :dst/f32 0.1))",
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
        "xyz.dst/f32",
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
        "xyz.dst/f32",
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
